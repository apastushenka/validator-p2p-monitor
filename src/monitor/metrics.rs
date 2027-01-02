use std::fmt;

use prometheus_client::{
    collector::Collector,
    encoding::{DescriptorEncoder, EncodeLabelSet, EncodeMetric},
    metrics::{
        MetricType,
        family::Family,
        gauge::ConstGauge,
        histogram::{Histogram, exponential_buckets},
    },
    registry::{Registry, Unit},
};
use strum::{IntoDiscriminant, IntoEnumIterator};
use tokio::sync::watch;

use super::report::Report;
use crate::{
    address,
    network::ReachabilityKind,
    record::{RecordStatus, RecordStatusKind},
};

#[derive(Clone)]
pub struct Metrics {
    pub check_duration: Family<CheckLabels, Histogram>,
}

impl Metrics {
    pub fn new(registry: &mut Registry, report_rx: watch::Receiver<Option<Report>>) -> Self {
        // Up to minutes: the lookup may run to its 60 s timeout, and the dials follow one by one.
        let check_duration = Family::<CheckLabels, Histogram>::new_with_constructor(|| {
            Histogram::new(exponential_buckets(0.5, 2.0, 10))
        });
        // Every status shows from the start, rather than after its first check.
        for record in RecordStatusKind::iter() {
            check_duration.get_or_create_owned(&CheckLabels { record });
        }

        registry.register_with_unit(
            "check_duration",
            "How long a check of one validator took, with the DHT lookup and the dials, by the \
             status of the validator's record",
            Unit::Seconds,
            check_duration.clone(),
        );
        registry.register_collector(Box::new(ReportCollector(report_rx)));

        Self { check_duration }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct CheckLabels {
    pub record: RecordStatusKind,
}

/// Reads the report at each scrape, so that the series follow the set and the last checks.
#[derive(Debug)]
struct ReportCollector(watch::Receiver<Option<Report>>);

impl Collector for ReportCollector {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), fmt::Error> {
        let report = self.0.borrow();
        let Some(report) = report.as_ref() else {
            return Ok(());
        };

        let validators = ConstGauge::new(report.validators.len());
        let metric = encoder.encode_descriptor(
            "validators",
            "The validators of the current set, including those not checked yet.",
            None,
            validators.metric_type(),
        )?;
        validators.encode(metric)?;

        let mut reachability = encoder.encode_descriptor(
            "reachability",
            "The state of the last check of each validator in each IP family: whether it took \
             connections at the addresses it publishes, or how far a dial got. Each state has a \
             series: 1 for the state of the last check, 0 for the others.",
            None,
            MetricType::Gauge,
        )?;

        for (account, check) in &report.validators {
            let Some(check) = check else {
                continue;
            };

            let account = account.display(report.ss58_prefix).to_string();
            for (family, last) in [
                (address::Family::Ipv4, &check.ipv4),
                (address::Family::Ipv6, &check.ipv6),
            ] {
                for state in ReachabilityKind::iter() {
                    let labels = ReachabilityLabels {
                        account: account.clone(),
                        family,
                        state,
                    };
                    let metric = reachability.encode_family(&labels)?;
                    let value = i64::from(state == last.discriminant());
                    ConstGauge::new(value).encode(metric)?;
                }
            }
        }

        let mut peer = encoder.encode_descriptor(
            "peer",
            "The peers that each validator's newest records name, by PeerId in the label peer_id. \
             A validator has more than one while records without a creation time name different \
             peers, as after a node key change. The label agent_version is what the peer said of \
             itself in the last check, empty if the check got none.",
            None,
            MetricType::Info,
        )?;

        for (account, check) in &report.validators {
            let Some(check) = check else {
                continue;
            };
            let RecordStatus::Found { peer_ids } = &check.record else {
                continue;
            };

            let account = account.display(report.ss58_prefix).to_string();
            for peer_id in peer_ids {
                let labels = PeerLabels {
                    account: account.clone(),
                    peer_id: peer_id.to_string(),
                    agent_version: check.agent_version(*peer_id).map(str::to_owned),
                };
                peer.encode_info(&labels)?;
            }
        }

        Ok(())
    }
}

#[derive(EncodeLabelSet)]
struct ReachabilityLabels {
    account: String,
    family: address::Family,
    state: ReachabilityKind,
}

#[derive(EncodeLabelSet)]
struct PeerLabels {
    account: String,
    peer_id: String,
    agent_version: Option<String>,
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use libp2p::PeerId;
    use prometheus_client::{encoding::text::encode, registry::Registry};
    use strum::IntoEnumIterator;
    use time::OffsetDateTime;
    use tokio::sync::watch;

    use super::ReportCollector;
    use crate::{
        account::Account,
        monitor::{check::Check, report::Report},
        network::{Reachability, ReachabilityKind},
        record::RecordStatus,
    };

    fn account(index: u8) -> Account {
        Account::Id32([index; 32])
    }

    /// The samples of one metric, each as its labels and value.
    fn samples(name: &str, validators: BTreeMap<Account, Option<Check>>) -> Vec<String> {
        let (_report_tx, report_rx) = watch::channel(Some(Report { ss58_prefix: 0, validators }));
        let mut registry = Registry::default();
        registry.register_collector(Box::new(ReportCollector(report_rx)));

        let mut text = String::new();
        encode(&mut text, &registry).unwrap();
        text.lines()
            .filter_map(|line| line.strip_prefix(name))
            .map(str::to_owned)
            .collect()
    }

    #[test]
    fn last_state_is_one_and_the_others_zero() {
        let check = Check {
            record: RecordStatus::Found { peer_ids: BTreeSet::new() },
            ipv4: Reachability::Reachable {
                peer_id: PeerId::random(),
                agent_version: None,
            },
            ipv6: Reachability::NoPublicAddresses,
            checked_at: OffsetDateTime::UNIX_EPOCH,
        };
        let samples = samples(
            "reachability",
            BTreeMap::from([(account(0), Some(check)), (account(1), None)]),
        );

        let ss58 = account(0).display(0).to_string();
        let ones: Vec<_> = samples
            .iter()
            .filter_map(|sample| sample.strip_suffix(" 1"))
            .collect();
        assert_eq!(
            ones,
            [
                format!(r#"{{account="{ss58}",family="Ipv4",state="Reachable"}}"#),
                format!(r#"{{account="{ss58}",family="Ipv6",state="NoPublicAddresses"}}"#),
            ]
        );
        // The unchecked validator has no samples, so all the zeros are the other states of the
        // checked one.
        let zeros = samples
            .iter()
            .filter(|sample| sample.ends_with(" 0"))
            .count();
        assert_eq!(zeros, 2 * (ReachabilityKind::iter().count() - 1));
    }

    #[test]
    fn each_peer_of_a_checked_validator_has_a_series() {
        let identified = PeerId::random();
        let peer_ids = BTreeSet::from([identified, PeerId::random()]);
        let check = Check {
            record: RecordStatus::Found { peer_ids: peer_ids.clone() },
            ipv4: Reachability::Reachable {
                peer_id: identified,
                agent_version: Some("Node/v1.2.3 (name)".to_string()),
            },
            ipv6: Reachability::NoPublicAddresses,
            checked_at: OffsetDateTime::UNIX_EPOCH,
        };
        let samples = samples(
            "peer_info",
            BTreeMap::from([(account(0), Some(check)), (account(1), None)]),
        );

        let ss58 = account(0).display(0).to_string();
        let expected: Vec<_> = peer_ids
            .iter()
            .map(|peer_id| {
                let agent_version = if *peer_id == identified {
                    "Node/v1.2.3 (name)"
                } else {
                    ""
                };
                format!(
                    r#"{{account="{ss58}",peer_id="{peer_id}",agent_version="{agent_version}"}} 1"#
                )
            })
            .collect();
        assert_eq!(samples, expected);
    }
}
