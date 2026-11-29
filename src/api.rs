//! The HTTP API, which for now only tells whether the monitor is alive and whether it is ready.

use axum::{Router, extract::State, http::StatusCode, routing::get};
use tokio::sync::watch;

pub fn router(ready: watch::Receiver<bool>) -> Router {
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
