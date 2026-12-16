//! One check of one validator: what the monitor finds out about it in one go. For now that is
//! whether it published a valid record in the DHT and which peers the record names, and whether it
//! takes connections at the addresses it publishes in each IP family.

use std::{
    cmp,
    collections::{BTreeSet, HashMap},
};

use libp2p::{Multiaddr, PeerId};
use time::OffsetDateTime;

use crate::{
    address::Family,
    chain::Validator,
    network::{Network, Reachability},
    record::{DhtRecord, RecordStatus},
};

#[derive(Debug)]
pub struct Check {
    pub record: RecordStatus,
    pub ipv4: Reachability,
    pub ipv6: Reachability,
    pub peer_ids: BTreeSet<PeerId>,
    pub checked_at: OffsetDateTime,
}

pub async fn run(
    network: Network,
    validator: Validator,
    max_addresses_per_record: usize,
) -> anyhow::Result<Check> {
    let lookup = network
        .find_record(validator.authority_discovery_key)
        .await?;

    let dht_record = DhtRecord::decode(
        &lookup,
        &validator.authority_discovery_key,
        max_addresses_per_record,
    );

    let (ipv4, ipv6) = tokio::try_join!(
        reachability(&network, dht_record.addresses(Family::Ipv4)),
        reachability(&network, dht_record.addresses(Family::Ipv6)),
    )?;

    tracing::info!(
        outcome = ?dht_record.status(),
        versions = lookup.versions.len(),
        peers_answered = lookup.peers_answered,
        ?ipv4,
        ?ipv6,
        "checked",
    );

    Ok(Check {
        record: dht_record.status(),
        ipv4,
        ipv6,
        peer_ids: dht_record.peer_ids(),
        checked_at: OffsetDateTime::now_utc(),
    })
}

async fn reachability(
    network: &Network,
    peers: HashMap<PeerId, Vec<Multiaddr>>,
) -> anyhow::Result<Reachability> {
    if peers.is_empty() {
        return Ok(Reachability::NoPublicAddresses);
    }

    let mut best = Reachability::MIN;
    for (peer_id, addresses) in peers {
        let reachability = network.probe(peer_id, addresses).await?;

        best = cmp::max(best, reachability);
        if best == Reachability::Reachable {
            break;
        }
    }

    Ok(best)
}
