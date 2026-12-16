//! The HTTP API, which for now only tells whether the monitor is alive and whether it is ready.

use std::net::SocketAddr;

use anyhow::Context;
use axum::{Router, extract::State, http::StatusCode, routing::get};
use tokio::{net::TcpListener, sync::watch};

use crate::monitor::Report;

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
