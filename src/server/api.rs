//! The HTTP API, which for now only tells whether the monitor is alive and whether it is ready.

use std::net::SocketAddr;

use anyhow::Context;
use axum::{Router, extract::State, http::StatusCode, routing::get};
use tokio::{net::TcpListener, sync::watch};

pub async fn serve(
    address: SocketAddr,
    readiness_rx: watch::Receiver<bool>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("failed to listen on {address}"))?;
    tracing::info!(%address, "serving the API");

    axum::serve(listener, router(readiness_rx))
        .with_graceful_shutdown(shutdown)
        .await
        .context("the API server failed")
}

fn router(readiness_rx: watch::Receiver<bool>) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/health/readiness", get(readiness))
        .with_state(readiness_rx)
}

/// OK for as long as the server answers: a fatal error stops the whole monitor.
async fn health() -> StatusCode {
    StatusCode::OK
}

/// Ready once the monitor has joined the DHT and read the validator set.
async fn readiness(State(readiness_rx): State<watch::Receiver<bool>>) -> StatusCode {
    if *readiness_rx.borrow() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}
