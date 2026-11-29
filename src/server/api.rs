//! The HTTP API, which for now only tells whether the monitor is alive and whether it is ready.

use std::net::SocketAddr;

use anyhow::Context;
use axum::{Router, extract::State, http::StatusCode, routing::get};
use tokio::{net::TcpListener, sync::watch};

pub async fn serve(
    address: SocketAddr,
    ready: watch::Receiver<bool>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("failed to listen on {address}"))?;
    tracing::info!(%address, "serving the API");

    axum::serve(listener, router(ready))
        .with_graceful_shutdown(shutdown)
        .await
        .context("the API server failed")
}

fn router(ready: watch::Receiver<bool>) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/health/readiness", get(readiness))
        .with_state(ready)
}

/// OK for as long as the server answers: a fatal error stops the whole monitor.
async fn health() -> StatusCode {
    StatusCode::OK
}

/// Ready once the monitor has joined the DHT and read the validator set.
async fn readiness(State(ready): State<watch::Receiver<bool>>) -> StatusCode {
    if *ready.borrow() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}
