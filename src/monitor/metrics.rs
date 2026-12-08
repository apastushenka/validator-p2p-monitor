use prometheus_client::{
    encoding::EncodeLabelSet,
    metrics::{
        family::Family,
        histogram::{Histogram, exponential_buckets},
    },
    registry::{Registry, Unit},
};

use crate::record::RecordStatus;

#[derive(Clone)]
pub struct Metrics {
    pub check_duration: Family<CheckLabels, Histogram>,
}

impl Metrics {
    pub fn new(registry: &mut Registry) -> Self {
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

        Self { check_duration }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct CheckLabels {
    pub record: RecordStatus,
}
