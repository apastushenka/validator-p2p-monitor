use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
};

use anyhow::Context;
use axum::{
    Router,
    extract::State,
    http::{StatusCode, header},
    response::IntoResponse,
    routing::get,
};
use prometheus_client::{encoding::text::encode, registry::Registry};
use tokio::net::TcpListener;

/// prometheus-client writes OpenMetrics text.
const CONTENT_TYPE: &str = "application/openmetrics-text; version=1.0.0; charset=utf-8";

pub async fn serve(
    address: SocketAddr,
    registry: Arc<Mutex<Registry>>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("failed to listen on {address}"))?;
    tracing::info!(%address, "serving metrics");

    axum::serve(listener, router(registry))
        .with_graceful_shutdown(shutdown)
        .await
        .context("the metrics server failed")
}

fn router(registry: Arc<Mutex<Registry>>) -> Router {
    Router::new()
        .route("/metrics", get(metrics))
        .with_state(registry)
}

async fn metrics(
    State(registry): State<Arc<Mutex<Registry>>>,
) -> Result<impl IntoResponse, StatusCode> {
    let mut body = String::new();
    let registry = registry
        .lock()
        .expect("nothing panics while the registry is locked");
    encode(&mut body, &registry).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(([(header::CONTENT_TYPE, CONTENT_TYPE)], body))
}
