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
use tokio::sync::watch;

use super::report::Report;
use crate::{address, network::Reachability, record::RecordStatus};

#[derive(Clone)]
pub struct Metrics {
    pub check_duration: Family<CheckLabels, Histogram>,
}

impl Metrics {
    pub fn new(registry: &mut Registry, report_rx: watch::Receiver<Report>) -> Self {
        // Up to minutes: the lookup may run to its 60 s timeout, and the dials follow one by one.
        let check_duration = Family::<CheckLabels, Histogram>::new_with_constructor(|| {
            Histogram::new(exponential_buckets(0.5, 2.0, 10))
        });
        // Every status shows from the start, rather than after its first check.
        for record in [
            RecordStatus::Found,
            RecordStatus::Invalid,
            RecordStatus::NotFound,
            RecordStatus::Timeout,
        ] {
            check_duration.get_or_create_owned(&CheckLabels { record });
        }

        registry.register_with_unit(
            "check_duration",
            "How long a check of one validator took, from the DHT lookup to the last dial, by the \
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
    pub record: RecordStatus,
}

/// Reads the report at each scrape, so that the series follow the set and the last checks.
#[derive(Debug)]
struct ReportCollector(watch::Receiver<Report>);

impl Collector for ReportCollector {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), fmt::Error> {
        let report = self.0.borrow();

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
             connections at the addresses it publishes, or how far a dial got. The value is \
             always 1.",
            None,
            MetricType::Gauge,
        )?;

        for (account, check) in &report.validators {
            let Some(check) = check else {
                continue;
            };

            let account = account.display(report.ss58_prefix).to_string();
            for (family, state) in [
                (address::Family::Ipv4, check.ipv4),
                (address::Family::Ipv6, check.ipv6),
            ] {
                let labels = ReachabilityLabels {
                    account: account.clone(),
                    family,
                    state,
                };
                let metric = reachability.encode_family(&labels)?;
                ConstGauge::new(1).encode(metric)?;
            }
        }

        Ok(())
    }
}

#[derive(EncodeLabelSet)]
struct ReachabilityLabels {
    account: String,
    family: address::Family,
    state: Reachability,
}
