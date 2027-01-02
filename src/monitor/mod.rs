//! The monitor, which takes the validators in turn rather than in passes over the whole set.

mod check;
mod metrics;
mod report;
mod schedule;

use std::{cmp, pin::pin, sync::Mutex, time::Duration};

use futures::{Stream, StreamExt};
use prometheus_client::registry::Registry;
use tokio::{sync::watch, time::Instant};
use tokio_util::task::JoinMap;

pub use self::{check::Check, report::Report};
use self::{
    metrics::{CheckLabels, Metrics},
    schedule::Schedule,
};
use crate::{
    chain::{Chain, Validator, ValidatorSet},
    network::Network,
    record::RecordStatusKind,
};

/// The longest the session goes unread. Half the check interval keeps a change of the set from
/// going unnoticed for a whole interval; this cap keeps the set fresh with a long interval too.
const MAX_SESSION_POLL: Duration = Duration::from_secs(10 * 60);

/// The first check that fails stops the monitor.
pub async fn run(
    chain: Chain,
    network: Network,
    validator_set: ValidatorSet,
    interval: Duration,
    max_addresses_per_record: usize,
    report_tx: watch::Sender<Option<Report>>,
    registry: &Mutex<Registry>,
) -> anyhow::Result<()> {
    let ValidatorSet { session, validators } = validator_set;
    report_tx.send_replace(Some(Report::new(chain.ss58_prefix(), &validators)));

    let mut validator_set_updates = pin!(validator_set_updates(&chain, session, interval));

    let mut schedule = Schedule::new(validators, interval);
    let mut checks = JoinMap::new();

    let metrics = {
        let mut registry = registry
            .lock()
            .expect("nothing panics while the registry is locked");
        Metrics::new(
            registry.sub_registry_with_prefix(crate::METRICS_PREFIX),
            report_tx.subscribe(),
        )
    };

    loop {
        tokio::select! {
            Some(validator) = schedule.next_check() => {
                // A validator whose last check is still running lets its turn pass, so two checks
                // of it never run at once.
                if checks.contains_key(&validator.account) {
                    tracing::warn!(
                        account = %validator.account.display(chain.ss58_prefix()),
                        "skipped a check: the last one is still running",
                    );
                } else {
                    checks.spawn(
                        validator.account,
                        check_task(
                            network.clone(),
                            validator,
                            max_addresses_per_record,
                            chain.ss58_prefix(),
                            metrics.clone(),
                        ),
                    );
                }
            }
            Some((account, finished)) = checks.join_next() => {
                let check = finished??;

                report_tx.send_modify(|report| {
                    if let Some(report) = report {
                        report.set_check(account, check);
                    }
                });
            }
            Some(validator_set) = validator_set_updates.next() => {
                report_tx.send_modify(|report| {
                    if let Some(report) = report {
                        report.update(&validator_set.validators);
                    }
                });

                let (added, removed) = schedule.update(validator_set.validators);
                tracing::info!(
                    session = validator_set.session,
                    added,
                    removed,
                    "updated the validator set",
                );
            }
        }
    }
}

/// The validator set of each new session. A failed read is only logged: the checks need the DHT
/// rather than the RPC, so trouble with the RPC holds up only the next update of the set.
fn validator_set_updates(
    chain: &Chain,
    session: u32,
    interval: Duration,
) -> impl Stream<Item = ValidatorSet> + '_ {
    let period = cmp::min(interval / 2, MAX_SESSION_POLL);

    chain
        .watch_validator_set(session, period)
        .filter_map(|read| async move {
            match read {
                Ok(validator_set) => Some(validator_set),
                Err(err) => {
                    tracing::warn!(
                        "{}; the validator set stays as it was",
                        crate::message(&err)
                    );
                    None
                }
            }
        })
}

#[tracing::instrument(
    name = "validator",
    skip_all,
    fields(account = %validator.account.display(ss58_prefix)),
)]
async fn check_task(
    network: Network,
    validator: Validator,
    max_addresses_per_record: usize,
    ss58_prefix: u16,
    metrics: Metrics,
) -> anyhow::Result<Check> {
    let start = Instant::now();
    let check = check::run(network, validator, max_addresses_per_record).await?;

    metrics
        .check_duration
        .get_or_create(&CheckLabels {
            record: RecordStatusKind::from(&check.record),
        })
        .observe(start.elapsed().as_secs_f64());

    Ok(check)
}
