//! Decoding and verification of a validator's authority discovery record, what its lookup came
//! to, and which of its addresses to dial in each IP family, without the network.

use std::{
    collections::{BTreeSet, HashMap},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, bail, ensure};
use itertools::Itertools;
use libp2p::{Multiaddr, PeerId, identity::PublicKey};
use parity_scale_codec::Decode;
use prometheus_client::encoding::EncodeLabelValue;
use prost::Message;
use serde::Serialize;

use crate::{
    address::{self, Family},
    network::RecordLookup,
};

/// The schnorrkel signing context of every sr25519 signature in Substrate, `SIGNING_CTX` in
/// sp-core.
const SIGNING_CONTEXT: &[u8] = b"substrate";

/// A validator's record as one lookup found it: the newest of the versions that pass verification.
pub struct DhtRecord<'a> {
    lookup: &'a RecordLookup,
    records: Vec<Record>,
}

impl<'a> DhtRecord<'a> {
    /// Verifies each version and keeps the records that `newest` picks from those that pass, each
    /// with only its first `max_addresses` addresses.
    pub fn decode(
        lookup: &'a RecordLookup,
        authority_discovery_key: &[u8; 32],
        max_addresses: usize,
    ) -> Self {
        let verified = lookup
            .versions
            .iter()
            .filter_map(|value| Record::decode(value, authority_discovery_key).ok());

        let mut records = newest(verified);
        for record in &mut records {
            record.truncate_addresses(max_addresses);
        }

        Self { lookup, records }
    }

    pub fn status(&self) -> RecordStatus {
        if !self.records.is_empty() {
            RecordStatus::Found {
                peer_ids: self.records.iter().map(|record| record.peer_id).collect(),
            }
        } else if !self.lookup.versions.is_empty() {
            RecordStatus::Invalid
        } else if self.lookup.timed_out {
            RecordStatus::Timeout
        } else {
            RecordStatus::NotFound
        }
    }

    /// Grouped by peer: after a node key change, records without a creation time name both peers.
    pub fn addresses(&self, family: Family) -> HashMap<PeerId, Vec<Multiaddr>> {
        self.records
            .iter()
            .flat_map(|record| {
                record
                    .dialable(family)
                    .map(move |address| (record.peer_id, address))
            })
            .unique()
            .into_group_map()
    }
}

#[derive(Debug, PartialEq, strum::EnumDiscriminants)]
#[strum_discriminants(
    name(RecordStatusKind),
    derive(Hash, EncodeLabelValue, Serialize, strum::EnumIter)
)]
pub enum RecordStatus {
    /// A version passed verification, even if the lookup then ran out of time. `peer_ids` also has
    /// the peers with no address to dial.
    Found { peer_ids: BTreeSet<PeerId> },
    /// Peers returned the record, but no version could be decoded and verified.
    Invalid,
    /// The lookup ended in time, and no peer returned the record.
    NotFound,
    /// The lookup ran out of time before any peer returned the record.
    Timeout,
}

/// The records with the latest creation time, each once. The node counts a record without a time
/// as the oldest, so several different records stay when none has a time. The same record comes
/// back in several versions, as each republishing signs it anew and sr25519 signatures differ
/// every time.
fn newest(records: impl IntoIterator<Item = Record>) -> Vec<Record> {
    records
        .into_iter()
        .unique()
        .max_set_by_key(|record| record.creation_time)
}

/// A record that passed both signature checks.
#[derive(Clone, PartialEq, Eq, Hash)]
struct Record {
    /// The peer the addresses name, whose key signed the record.
    peer_id: PeerId,
    /// The published addresses, without those that name no peer.
    addresses: Vec<Multiaddr>,
    /// Absent from records older than RFC-0091.
    creation_time: Option<SystemTime>,
}

impl Record {
    /// Decode and verify one value found under the key `sha256(authority_discovery_key)`.
    ///
    /// Checks both signatures, as the node does, so a peer that answers the lookup cannot forge
    /// the record.
    fn decode(value: &[u8], authority_discovery_key: &[u8; 32]) -> anyhow::Result<Self> {
        let signed = schema::SignedAuthorityRecord::decode(value)
            .context("decode the signed authority record")?;
        signed.verify_authority_signature(authority_discovery_key)?;

        let record = schema::AuthorityRecord::decode(signed.record.as_slice())
            .context("decode the authority record")?;

        // Like the node, skip the addresses that name no peer.
        let addresses: Vec<_> = record
            .addresses
            .into_iter()
            .map(Multiaddr::try_from)
            .collect::<Result<Vec<_>, _>>()
            .context("decode a published address")?
            .into_iter()
            .filter(|published| address::peer_id(published).is_some())
            .collect();

        let peer_id = single_peer_id(&addresses)?;
        signed.verify_peer_signature(peer_id)?;

        let creation_time = record.creation_time.and_then(|time| {
            let nanos = u128::decode(&mut time.timestamp.as_slice()).ok()?;
            from_unix_nanos(nanos)
        });

        Ok(Self {
            peer_id,
            addresses,
            creation_time,
        })
    }

    /// As a node does with another validator's record: it takes the first addresses in the
    /// record's order, after checking that all of them name one peer.
    fn truncate_addresses(&mut self, max: usize) {
        if self.addresses.len() > max {
            tracing::debug!(
                peer_id = %self.peer_id,
                published = self.addresses.len(),
                kept = max,
                "kept only the first addresses of the record",
            );
            self.addresses.truncate(max);
        }
    }

    fn dialable(&self, family: Family) -> impl Iterator<Item = Multiaddr> {
        self.addresses
            .iter()
            .filter_map(move |address| address::for_family(address, family))
            .filter(address::is_over_tcp)
            .filter(address::is_public)
    }
}

impl schema::SignedAuthorityRecord {
    fn verify_authority_signature(&self, authority_key: &[u8; 32]) -> anyhow::Result<()> {
        // schnorrkel's error implements `std::error::Error` only with its `failure` feature.
        let public = schnorrkel::PublicKey::from_bytes(authority_key)
            .map_err(anyhow::Error::msg)
            .context("decode the validator's key")?;
        let signature = schnorrkel::Signature::from_bytes(&self.auth_signature)
            .map_err(anyhow::Error::msg)
            .context("decode the authority signature")?;

        public
            .verify_simple(SIGNING_CONTEXT, &self.record, &signature)
            .map_err(anyhow::Error::msg)
            .context("the authority signature does not match the validator's key")
    }

    /// Also checks that the key is the peer the addresses name.
    fn verify_peer_signature(&self, peer_id: PeerId) -> anyhow::Result<()> {
        // A Polkadot node rejects a record without the peer signature too: its service turns on
        // `strict_record_validation`, which the library leaves off.
        let signature = self
            .peer_signature
            .as_ref()
            .context("the record carries no peer signature")?;

        let public_key = PublicKey::try_decode_protobuf(&signature.public_key)
            .context("decode the peer public key")?;

        ensure!(
            public_key.to_peer_id() == peer_id,
            "the peer public key does not match the peer the addresses name"
        );
        ensure!(
            public_key.verify(&self.record, &signature.signature),
            "the peer signature does not match its key"
        );
        Ok(())
    }
}

/// `Duration::from_nanos_u128` panics past `Duration::MAX`, and the nanoseconds come from a peer.
fn from_unix_nanos(nanos: u128) -> Option<SystemTime> {
    if nanos > Duration::MAX.as_nanos() {
        return None;
    }
    UNIX_EPOCH.checked_add(Duration::from_nanos_u128(nanos))
}

/// The authority publishes all its addresses for its own single peer.
fn single_peer_id(addresses: &[Multiaddr]) -> anyhow::Result<PeerId> {
    match addresses
        .iter()
        .filter_map(address::peer_id)
        .all_equal_value()
    {
        Ok(peer_id) => Ok(peer_id),
        Err(None) => bail!("the record carries no address that names a peer"),
        Err(Some(_)) => bail!("the published addresses name different peers"),
    }
}

/// The record format of authority discovery, written by hand from substrate's
/// [dht-v3.proto](https://github.com/paritytech/polkadot-sdk/blob/0f50c61a952e6ec776df557d8ffd54f341bd8b6a/substrate/client/authority-discovery/src/worker/schema/dht-v3.proto).
/// The field tags must match it: only they reach the wire.
mod schema {
    /// The serialized [`AuthorityRecord`] with the authority's and the peer's signatures over it;
    /// the peer's is missing before substrate#10317 (2021).
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct SignedAuthorityRecord {
        #[prost(bytes = "vec", tag = "1")]
        pub record: Vec<u8>,
        #[prost(bytes = "vec", tag = "2")]
        pub auth_signature: Vec<u8>,
        #[prost(message, optional, tag = "3")]
        pub peer_signature: Option<PeerSignature>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct PeerSignature {
        #[prost(bytes = "vec", tag = "1")]
        pub signature: Vec<u8>,
        #[prost(bytes = "vec", tag = "2")]
        pub public_key: Vec<u8>,
    }

    /// The signed body: the addresses, and, since RFC-0091, the time the authority built it.
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct AuthorityRecord {
        #[prost(bytes = "vec", repeated, tag = "1")]
        pub addresses: Vec<Vec<u8>>,
        #[prost(message, optional, tag = "2")]
        pub creation_time: Option<TimestampInfo>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct TimestampInfo {
        /// Nanoseconds since the Unix epoch, SCALE-encoded as a `u128`.
        #[prost(bytes = "vec", tag = "1")]
        pub timestamp: Vec<u8>,
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeSet, HashMap},
        time::{Duration, UNIX_EPOCH},
    };

    use libp2p::{Multiaddr, PeerId, identity::Keypair};
    use parity_scale_codec::Encode;
    use prost::Message as _;

    use super::{DhtRecord, Record, RecordStatus, SIGNING_CONTEXT, newest, schema};
    use crate::{address::Family, network::RecordLookup};

    fn keys() -> (schnorrkel::Keypair, [u8; 32], Keypair) {
        let authority = schnorrkel::Keypair::generate();
        let authority_key = authority.public.to_bytes();
        (authority, authority_key, Keypair::generate_ed25519())
    }

    fn address(peer: &Keypair, ip: &str) -> Multiaddr {
        format!("/ip4/{ip}/tcp/30333/p2p/{}", peer.public().to_peer_id())
            .parse()
            .unwrap()
    }

    fn encode_record(addresses: &[Multiaddr], creation_time: Option<u128>) -> Vec<u8> {
        schema::AuthorityRecord {
            addresses: addresses.iter().map(Multiaddr::to_vec).collect(),
            creation_time: creation_time
                .map(|time| schema::TimestampInfo { timestamp: time.encode() }),
        }
        .encode_to_vec()
    }

    fn sign_as_peer(peer: &Keypair, bytes: &[u8]) -> schema::PeerSignature {
        schema::PeerSignature {
            signature: peer.sign(bytes).unwrap(),
            public_key: peer.public().encode_protobuf(),
        }
    }

    fn sign_as_authority(
        authority: &schnorrkel::Keypair,
        record: Vec<u8>,
        peer_signature: Option<schema::PeerSignature>,
    ) -> Vec<u8> {
        schema::SignedAuthorityRecord {
            auth_signature: authority
                .sign_simple(SIGNING_CONTEXT, &record)
                .to_bytes()
                .to_vec(),
            peer_signature,
            record,
        }
        .encode_to_vec()
    }

    /// The value a node publishes: the record signed by the authority and by the peer.
    fn published(
        authority: &schnorrkel::Keypair,
        peer: &Keypair,
        addresses: &[Multiaddr],
        creation_time: Option<u128>,
    ) -> Vec<u8> {
        let record = encode_record(addresses, creation_time);
        let peer_signature = sign_as_peer(peer, &record);
        sign_as_authority(authority, record, Some(peer_signature))
    }

    /// Why the value is rejected, with the causes, so a test can tell which check failed.
    fn rejection(value: &[u8], authority_key: &[u8; 32]) -> String {
        match Record::decode(value, authority_key) {
            Ok(_) => panic!("the record was accepted"),
            Err(err) => format!("{err:#}"),
        }
    }

    #[test]
    fn verified_record_keeps_peer_addresses_and_time() {
        let (authority, authority_key, peer) = keys();
        let addresses = [address(&peer, "1.2.3.4"), address(&peer, "5.6.7.8")];
        let value = published(
            &authority,
            &peer,
            &addresses,
            Some(1_700_000_000_123_456_789),
        );

        let record = Record::decode(&value, &authority_key).unwrap();

        assert_eq!(record.peer_id, peer.public().to_peer_id());
        assert_eq!(record.addresses, addresses);
        assert_eq!(
            record.creation_time,
            Some(UNIX_EPOCH + Duration::new(1_700_000_000, 123_456_789))
        );
    }

    #[test]
    fn record_without_creation_time_has_none() {
        let (authority, authority_key, peer) = keys();
        let value = published(&authority, &peer, &[address(&peer, "1.2.3.4")], None);

        let record = Record::decode(&value, &authority_key).unwrap();

        assert_eq!(record.creation_time, None);
    }

    #[test]
    fn creation_time_beyond_system_time_is_none() {
        let (authority, authority_key, peer) = keys();
        let addresses = [address(&peer, "1.2.3.4")];
        let value = published(&authority, &peer, &addresses, Some(u128::MAX));

        let record = Record::decode(&value, &authority_key).unwrap();

        assert_eq!(record.creation_time, None);
    }

    #[test]
    fn address_that_names_no_peer_is_skipped() {
        let (authority, authority_key, peer) = keys();
        let named = address(&peer, "1.2.3.4");
        let unnamed: Multiaddr = "/ip4/5.6.7.8/tcp/30333".parse().unwrap();
        let value = published(&authority, &peer, &[named.clone(), unnamed], None);

        let record = Record::decode(&value, &authority_key).unwrap();

        assert_eq!(record.addresses, [named]);
    }

    #[test]
    fn record_signed_by_another_authority_is_rejected() {
        let (authority, _, peer) = keys();
        let other_key = schnorrkel::Keypair::generate().public.to_bytes();
        let value = published(&authority, &peer, &[address(&peer, "1.2.3.4")], None);

        assert!(rejection(&value, &other_key).contains("does not match the validator's key"));
    }

    #[test]
    fn record_without_peer_signature_is_rejected() {
        let (authority, authority_key, peer) = keys();
        let record = encode_record(&[address(&peer, "1.2.3.4")], None);
        let value = sign_as_authority(&authority, record, None);

        assert!(rejection(&value, &authority_key).contains("carries no peer signature"));
    }

    #[test]
    fn record_signed_by_another_peer_is_rejected() {
        let (authority, authority_key, peer) = keys();
        let record = encode_record(&[address(&peer, "1.2.3.4")], None);
        let impostor = sign_as_peer(&Keypair::generate_ed25519(), &record);
        let value = sign_as_authority(&authority, record, Some(impostor));

        assert!(
            rejection(&value, &authority_key)
                .contains("does not match the peer the addresses name")
        );
    }

    #[test]
    fn peer_signature_over_other_bytes_is_rejected() {
        let (authority, authority_key, peer) = keys();
        let record = encode_record(&[address(&peer, "1.2.3.4")], None);
        let value = sign_as_authority(&authority, record, Some(sign_as_peer(&peer, b"other")));

        assert!(
            rejection(&value, &authority_key).contains("peer signature does not match its key")
        );
    }

    #[test]
    fn record_whose_addresses_name_different_peers_is_rejected() {
        let (authority, authority_key, peer) = keys();
        let other = Keypair::generate_ed25519();
        let addresses = [address(&peer, "1.2.3.4"), address(&other, "5.6.7.8")];
        let value = published(&authority, &peer, &addresses, None);

        assert!(rejection(&value, &authority_key).contains("name different peers"));
    }

    #[test]
    fn record_without_addresses_is_rejected() {
        let (authority, authority_key, peer) = keys();
        let value = published(&authority, &peer, &[], None);

        assert!(rejection(&value, &authority_key).contains("no address that names a peer"));
    }

    fn created(secs: Option<u64>) -> Record {
        Record {
            peer_id: PeerId::random(),
            addresses: Vec::new(),
            creation_time: secs.map(|secs| UNIX_EPOCH + Duration::from_secs(secs)),
        }
    }

    fn peers(records: &[Record]) -> Vec<PeerId> {
        records.iter().map(|record| record.peer_id).collect()
    }

    #[test]
    fn newest_record_is_kept() {
        let records = [created(Some(1)), created(Some(3)), created(Some(2))];
        let latest = records[1].peer_id;

        assert_eq!(peers(&newest(records)), [latest]);
    }

    #[test]
    fn record_without_time_loses_to_one_with_time() {
        let records = [created(None), created(Some(1))];
        let timed = records[1].peer_id;

        assert_eq!(peers(&newest(records)), [timed]);
    }

    #[test]
    fn records_without_times_all_stay() {
        let records = [created(None), created(None)];
        let all = peers(&records);

        assert_eq!(peers(&newest(records)), all);
    }

    #[test]
    fn same_record_stays_once() {
        let record = created(None);
        let peer = record.peer_id;

        assert_eq!(peers(&newest([record.clone(), record])), [peer]);
    }

    #[test]
    fn records_with_the_same_time_all_stay() {
        let records = [created(Some(1)), created(Some(1))];
        let all = peers(&records);

        assert_eq!(peers(&newest(records)), all);
    }

    fn lookup(versions: Vec<Vec<u8>>, timed_out: bool) -> RecordLookup {
        RecordLookup {
            versions,
            timed_out,
            peers_answered: 0,
        }
    }

    fn status(versions: Vec<Vec<u8>>, timed_out: bool, authority_key: &[u8; 32]) -> RecordStatus {
        DhtRecord::decode(&lookup(versions, timed_out), authority_key, 16).status()
    }

    #[test]
    fn record_verified_before_timeout_is_found() {
        let (authority, authority_key, peer) = keys();
        let value = published(&authority, &peer, &[address(&peer, "1.2.3.4")], None);

        assert!(matches!(
            status(vec![value], true, &authority_key),
            RecordStatus::Found { .. }
        ));
    }

    #[test]
    fn versions_that_all_fail_verification_are_invalid() {
        let versions = vec![b"record".to_vec(); 2];

        assert!(matches!(
            status(versions.clone(), false, &[0; 32]),
            RecordStatus::Invalid
        ));
        assert!(matches!(
            status(versions, true, &[0; 32]),
            RecordStatus::Invalid
        ));
    }

    #[test]
    fn lookup_out_of_time_without_record_is_timeout() {
        assert!(matches!(
            status(Vec::new(), true, &[0; 32]),
            RecordStatus::Timeout
        ));
    }

    #[test]
    fn lookup_in_time_without_record_is_not_found() {
        assert!(matches!(
            status(Vec::new(), false, &[0; 32]),
            RecordStatus::NotFound
        ));
    }

    #[test]
    fn addresses_past_the_limit_are_dropped_before_the_split_by_family() {
        let (authority, authority_key, peer) = keys();
        let ipv4 = address(&peer, "8.8.8.8");
        let ipv6 = format!(
            "/ip6/2001:4860:4860::8888/tcp/30333/p2p/{}",
            peer.public().to_peer_id()
        )
        .parse()
        .unwrap();
        let value = published(&authority, &peer, &[ipv4.clone(), ipv6], None);

        let lookup = lookup(vec![value], false);
        let record = DhtRecord::decode(&lookup, &authority_key, 1);

        assert_eq!(
            record.addresses(Family::Ipv4),
            HashMap::from([(peer.public().to_peer_id(), vec![ipv4])])
        );
        assert_eq!(record.addresses(Family::Ipv6), HashMap::new());
    }

    #[test]
    fn address_past_the_limit_that_names_another_peer_rejects_the_record() {
        let (authority, authority_key, peer) = keys();
        let other = Keypair::generate_ed25519();
        let addresses = [address(&peer, "8.8.8.8"), address(&other, "8.8.4.4")];
        let value = published(&authority, &peer, &addresses, None);

        let lookup = lookup(vec![value], false);
        let record = DhtRecord::decode(&lookup, &authority_key, 1);

        assert!(matches!(record.status(), RecordStatus::Invalid));
    }

    fn records(records: &[(PeerId, &[&str])]) -> DhtRecord<'static> {
        static LOOKUP: RecordLookup = RecordLookup {
            versions: Vec::new(),
            timed_out: false,
            peers_answered: 0,
        };

        let records = records
            .iter()
            .map(|(peer_id, addresses)| Record {
                peer_id: *peer_id,
                addresses: multiaddrs(addresses),
                creation_time: None,
            })
            .collect();

        DhtRecord { lookup: &LOOKUP, records }
    }

    fn dialable(peers: &[(PeerId, &[&str])]) -> HashMap<PeerId, Vec<Multiaddr>> {
        peers
            .iter()
            .map(|(peer_id, addresses)| (*peer_id, multiaddrs(addresses)))
            .collect()
    }

    fn multiaddrs(addresses: &[&str]) -> Vec<Multiaddr> {
        addresses
            .iter()
            .map(|address| address.parse().unwrap())
            .collect()
    }

    #[test]
    fn addresses_split_by_family() {
        let peer = PeerId::random();
        let records = records(&[(
            peer,
            &[
                "/ip4/8.8.8.8/tcp/30333",
                "/ip6/2001:4860:4860::8888/tcp/30333",
            ],
        )]);

        assert_eq!(
            records.addresses(Family::Ipv4),
            dialable(&[(peer, &["/ip4/8.8.8.8/tcp/30333"])])
        );
        assert_eq!(
            records.addresses(Family::Ipv6),
            dialable(&[(peer, &["/ip6/2001:4860:4860::8888/tcp/30333"])])
        );
    }

    #[test]
    fn private_addresses_are_not_dialable() {
        let peer = PeerId::random();
        let records = records(&[(
            peer,
            &[
                "/ip4/10.0.0.1/tcp/30333",
                "/ip4/8.8.8.8/tcp/30333",
                "/ip6/fd00::1/tcp/30333",
            ],
        )]);

        assert_eq!(
            records.addresses(Family::Ipv4),
            dialable(&[(peer, &["/ip4/8.8.8.8/tcp/30333"])])
        );
        assert_eq!(records.addresses(Family::Ipv6), HashMap::new());
    }

    #[test]
    fn name_counts_as_dialable() {
        let peer = PeerId::random();
        let records = records(&[(peer, &["/dns/example.com/tcp/30333"])]);

        assert_eq!(
            records.addresses(Family::Ipv4),
            dialable(&[(peer, &["/dns4/example.com/tcp/30333"])])
        );
        assert_eq!(
            records.addresses(Family::Ipv6),
            dialable(&[(peer, &["/dns6/example.com/tcp/30333"])])
        );
    }

    #[test]
    fn family_without_dialable_addresses_publishes_nothing() {
        let records = records(&[(
            PeerId::random(),
            &[
                "/ip4/8.8.8.8/tcp/30333",
                "/ip6/2001:4860:4860::8888/udp/30333/quic-v1",
            ],
        )]);

        assert_eq!(records.addresses(Family::Ipv6), HashMap::new());
    }

    #[test]
    fn records_of_one_peer_merge_without_repeats() {
        let peer = PeerId::random();
        let records = records(&[
            (peer, &["/ip4/8.8.8.8/tcp/30333"]),
            (peer, &["/ip4/8.8.8.8/tcp/30333", "/ip4/8.8.4.4/tcp/30333"]),
        ]);

        assert_eq!(
            records.addresses(Family::Ipv4),
            dialable(&[(peer, &["/ip4/8.8.8.8/tcp/30333", "/ip4/8.8.4.4/tcp/30333"])])
        );
    }

    #[test]
    fn records_of_different_peers_stay_apart() {
        let (old, new) = (PeerId::random(), PeerId::random());
        let records = records(&[
            (old, &["/ip4/8.8.8.8/tcp/30333"]),
            (new, &["/ip4/8.8.4.4/tcp/30333"]),
        ]);

        assert_eq!(
            records.addresses(Family::Ipv4),
            dialable(&[
                (old, &["/ip4/8.8.8.8/tcp/30333"]),
                (new, &["/ip4/8.8.4.4/tcp/30333"]),
            ])
        );
    }

    #[test]
    fn each_peer_comes_once_even_without_dialable_addresses() {
        let (old, new) = (PeerId::random(), PeerId::random());
        let records = records(&[
            (old, &["/ip4/10.0.0.1/tcp/30333"]),
            (new, &["/ip4/8.8.8.8/tcp/30333"]),
            (new, &["/ip4/8.8.4.4/tcp/30333"]),
        ]);

        let peer_ids = BTreeSet::from([old, new]);
        assert_eq!(records.status(), RecordStatus::Found { peer_ids });
    }
}
