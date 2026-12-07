use prometheus_client::{
    metrics::histogram::{Histogram, exponential_buckets},
    registry::{Registry, Unit},
};

#[derive(Clone)]
pub struct Metrics {
    pub check_duration: Histogram,
}

impl Metrics {
    pub fn new(registry: &mut Registry) -> Self {
        // Up to minutes: the lookup may run to its 60 s timeout, and the dials follow one by one.
        let check_duration = Histogram::new(exponential_buckets(0.5, 2.0, 10));
        registry.register_with_unit(
            "check_duration",
            "How long a check of one validator took, from the DHT lookup to the last dial",
            Unit::Seconds,
            check_duration.clone(),
        );

        Self { check_duration }
    }
}
