//! The HTTP API: whether the monitor is alive and ready, and the last check of each validator.

use std::net::SocketAddr;

use anyhow::Context;
use axum::{Json, Router, extract::State, http::StatusCode, routing::get};
use serde::Serialize;
use strum::IntoDiscriminant;
use time::OffsetDateTime;
use tokio::{net::TcpListener, sync::watch};

use crate::{monitor::Report, network::ReachabilityKind, record::RecordStatusKind};

pub async fn serve(
    address: SocketAddr,
    report_rx: watch::Receiver<Option<Report>>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("failed to listen on {address}"))?;
    tracing::info!(%address, "serving the API");

    axum::serve(listener, router(report_rx))
        .with_graceful_shutdown(shutdown)
        .await
        .context("the API server failed")
}

fn router(report_rx: watch::Receiver<Option<Report>>) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/health/readiness", get(readiness))
        .route("/validators", get(validators))
        .with_state(report_rx)
}

/// OK for as long as the server answers: a fatal error stops the whole monitor.
async fn health() -> StatusCode {
    StatusCode::OK
}

/// Ready once the monitor has joined the DHT and read the validator set: then the report appears.
async fn readiness(State(report_rx): State<watch::Receiver<Option<Report>>>) -> StatusCode {
    if report_rx.borrow().is_some() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn validators(
    State(report_rx): State<watch::Receiver<Option<Report>>>,
) -> Result<Json<ValidatorSet>, StatusCode> {
    let report = report_rx.borrow();
    if let Some(report) = report.as_ref() {
        Ok(Json(ValidatorSet::from(report)))
    } else {
        Err(StatusCode::SERVICE_UNAVAILABLE)
    }
}

#[derive(Serialize)]
struct ValidatorSet {
    validators: Vec<Validator>,
}

#[derive(Serialize)]
struct Validator {
    account: String,
    record: Option<RecordStatusKind>,
    ipv4: Option<ReachabilityKind>,
    ipv6: Option<ReachabilityKind>,
    #[serde(with = "time::serde::rfc3339::option")]
    checked_at: Option<OffsetDateTime>,
}

impl From<&Report> for ValidatorSet {
    fn from(report: &Report) -> Self {
        let validators = report
            .validators
            .iter()
            .map(|(account, check)| Validator {
                account: account.display(report.ss58_prefix).to_string(),
                record: check.as_ref().map(|check| check.record.discriminant()),
                ipv4: check.as_ref().map(|check| check.ipv4.discriminant()),
                ipv6: check.as_ref().map(|check| check.ipv6.discriminant()),
                checked_at: check
                    .as_ref()
                    .map(|check| check.checked_at.truncate_to_second()),
            })
            .collect();

        Self { validators }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use libp2p::PeerId;
    use serde_json::json;
    use time::OffsetDateTime;

    use super::ValidatorSet;
    use crate::{
        account::Account,
        monitor::{Check, Report},
        network::Reachability,
        record::RecordStatus,
    };

    #[test]
    fn unchecked_validator_comes_with_nulls() {
        let checked = Account::Id32([0; 32]);
        let unchecked = Account::Id32([1; 32]);
        let check = Check {
            record: RecordStatus::Found { peer_ids: BTreeSet::new() },
            ipv4: Reachability::Reachable {
                peer_id: PeerId::random(),
                agent_version: None,
            },
            ipv6: Reachability::NoPublicAddresses,
            checked_at: OffsetDateTime::from_unix_timestamp_nanos(1_797_405_888_500_000_000)
                .unwrap(),
        };
        let report = Report {
            ss58_prefix: 0,
            validators: BTreeMap::from([(checked, Some(check)), (unchecked, None)]),
        };

        assert_eq!(
            serde_json::to_value(ValidatorSet::from(&report)).unwrap(),
            json!({
                "validators": [
                    {
                        "account": checked.display(0).to_string(),
                        "record": "Found",
                        "ipv4": "Reachable",
                        "ipv6": "NoPublicAddresses",
                        "checked_at": "2026-12-16T07:24:48Z",
                    },
                    {
                        "account": unchecked.display(0).to_string(),
                        "record": null,
                        "ipv4": null,
                        "ipv6": null,
                        "checked_at": null,
                    },
                ]
            })
        );
    }
}
