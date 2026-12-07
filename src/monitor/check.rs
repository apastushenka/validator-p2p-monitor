//! One check of one validator: what the monitor finds out about it in one go. For now that is
//! whether it published a valid record in the DHT, and whether it takes connections at the
//! addresses it publishes in each IP family.

use std::cmp;

use crate::{
    address::Family,
    chain::Validator,
    network::{Network, Reachability},
    record::{DhtRecord, Published, RecordStatus},
};

pub async fn run(network: Network, validator: Validator) -> anyhow::Result<RecordStatus> {
    let lookup = network
        .find_record(validator.authority_discovery_key)
        .await?;

    let dht_record = DhtRecord::decode(&lookup, &validator.authority_discovery_key);

    let (ipv4, ipv6) = tokio::try_join!(
        reachability(&network, dht_record.addresses(Family::Ipv4)),
        reachability(&network, dht_record.addresses(Family::Ipv6)),
    )?;

    tracing::info!(
        outcome = %dht_record.status(),
        versions = lookup.versions.len(),
        peers_answered = lookup.peers_answered,
        %ipv4,
        %ipv6,
        "checked",
    );

    Ok(dht_record.status())
}

async fn reachability(network: &Network, published: Published) -> anyhow::Result<Reachability> {
    let peers = match published {
        Published::Dialable(peers) => peers,
        Published::OnlyPrivate => return Ok(Reachability::OnlyPrivate),
        Published::Nothing => return Ok(Reachability::NotPublished),
    };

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
