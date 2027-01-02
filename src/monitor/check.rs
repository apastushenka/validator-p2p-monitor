//! One check of one validator: what the monitor finds out about it in one go. For now that is
//! whether it published a valid record in the DHT and which peers the record names, whether it takes
//! connections at the addresses it publishes in each IP family, and its node's agent version.

use std::collections::HashMap;

use libp2p::{Multiaddr, PeerId};
use strum::IntoDiscriminant;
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
    pub checked_at: OffsetDateTime,
}

impl Check {
    pub fn agent_version(&self, peer_id: PeerId) -> Option<&str> {
        self.ipv4
            .agent_version(peer_id)
            .or_else(|| self.ipv6.agent_version(peer_id))
    }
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

    let record = dht_record.status();
    tracing::info!(
        outcome = ?record.discriminant(),
        versions = lookup.versions.len(),
        peers_answered = lookup.peers_answered,
        ipv4 = ?ipv4.discriminant(),
        ipv6 = ?ipv6.discriminant(),
        "checked",
    );

    Ok(Check {
        record,
        ipv4,
        ipv6,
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

        if reachability.discriminant() > best.discriminant() {
            best = reachability;
        }
        if matches!(best, Reachability::Reachable { .. }) {
            break;
        }
    }

    Ok(best)
}
