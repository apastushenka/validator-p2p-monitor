//! The monitor's HTTP servers: the API, open to anyone, and the metrics, which are not for the
//! public and so get a server of their own.

mod api;
mod metrics;

use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
};

use prometheus_client::registry::Registry;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::{cli::Cli, monitor::Report};

pub async fn serve(
    cli: &Cli,
    report_rx: watch::Receiver<Option<Report>>,
    registry: Arc<Mutex<Registry>>,
    token: CancellationToken,
) -> anyhow::Result<()> {
    let api_address = SocketAddr::new(cli.http_address, cli.http_port);
    let metrics_address = SocketAddr::new(cli.metrics_address, cli.metrics_port);

    // Joined rather than raced, so that a stop waits for both servers to close their connections.
    tokio::try_join!(
        api::serve(api_address, report_rx, token.clone().cancelled_owned()),
        metrics::serve(metrics_address, registry, token.cancelled_owned()),
    )?;

    Ok(())
}
