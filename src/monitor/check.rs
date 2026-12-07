//! One check of one validator: what the monitor finds out about it in one go. For now that is
//! whether it published a valid record in the DHT, and whether it takes connections at the
//! addresses it publishes in each IP family.

use std::cmp;

use crate::{
    address::Family,
    chain::Validator,
    network::{Network, Reachability, RecordLookup},
    record::{Published, Records},
};

#[derive(Clone, Copy, PartialEq, Eq, derive_more::Display)]
#[display(rename_all = "snake_case")]
pub enum Outcome {
    /// A version passed verification, even if the lookup then ran out of time.
    Found,
    /// Peers returned the record, but no version could be decoded and verified.
    Invalid,
    /// The lookup ended in time, and no peer returned the record.
    NotFound,
    /// The lookup ran out of time before any peer returned the record.
    Timeout,
}

impl Outcome {
    fn new(lookup: &RecordLookup, any_verified: bool) -> Self {
        if any_verified {
            Self::Found
        } else if !lookup.versions.is_empty() {
            Self::Invalid
        } else if lookup.timed_out {
            Self::Timeout
        } else {
            Self::NotFound
        }
    }
}

pub async fn run(network: Network, validator: Validator) -> anyhow::Result<Outcome> {
    let lookup = network
        .find_record(validator.authority_discovery_key)
        .await?;
    let records = Records::decode(&lookup.versions, &validator.authority_discovery_key);
    let outcome = Outcome::new(&lookup, !records.is_empty());
    let (ipv4, ipv6) = tokio::try_join!(
        reachability(&network, records.addresses(Family::Ipv4)),
        reachability(&network, records.addresses(Family::Ipv6)),
    )?;

    tracing::info!(
        %outcome,
        versions = lookup.versions.len(),
        peers_answered = lookup.peers_answered,
        %ipv4,
        %ipv6,
        "checked",
    );

    Ok(outcome)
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

#[cfg(test)]
mod tests {
    use super::Outcome;
    use crate::network::RecordLookup;

    fn outcome(versions: usize, any_verified: bool, timed_out: bool) -> Outcome {
        let lookup = RecordLookup {
            versions: vec![b"record".to_vec(); versions],
            timed_out,
            peers_answered: 0,
        };

        Outcome::new(&lookup, any_verified)
    }

    #[test]
    fn record_verified_before_timeout_is_found() {
        assert!(matches!(outcome(1, true, true), Outcome::Found));
    }

    #[test]
    fn versions_that_all_fail_verification_are_invalid() {
        assert!(matches!(outcome(2, false, false), Outcome::Invalid));
        assert!(matches!(outcome(2, false, true), Outcome::Invalid));
    }

    #[test]
    fn lookup_out_of_time_without_record_is_timeout() {
        assert!(matches!(outcome(0, false, true), Outcome::Timeout));
    }

    #[test]
    fn lookup_in_time_without_record_is_not_found() {
        assert!(matches!(outcome(0, false, false), Outcome::NotFound));
    }
}
