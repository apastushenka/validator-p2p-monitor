mod account;
mod address;
mod api;
mod chain;
mod check;
mod cli;
mod metrics;
mod network;
mod record;
mod service;

use std::{
    io::{self, IsTerminal},
    net::SocketAddr,
    process::ExitCode,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, bail};
use prometheus_client::registry::Registry;
use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
    sync::watch,
    time,
};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::{EnvFilter, filter::LevelFilter};

use crate::{chain::Chain, cli::Cli, network::Network};

/// A graceful stop gets this much time, less than the 10 s that `docker stop` waits before it
/// kills the process.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(8);

#[tokio::main]
async fn main() -> ExitCode {
    init_logging();

    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            tracing::error!("{}", message(&err));
            ExitCode::FAILURE
        }
    }
}

async fn run() -> anyhow::Result<()> {
    let cli = cli::parse();
    let shutdown = shutdown_signal()?;
    let token = CancellationToken::new();
    let (readiness, ready) = watch::channel(false);
    let registry = Arc::new(Registry::default());

    tokio::select! {
        result = serve(&cli, ready, registry, token.clone()) => result,
        result = monitor(&cli, readiness) => result,
        _ = async {
            shutdown.await;
            token.cancel();
            time::sleep(SHUTDOWN_TIMEOUT).await;
        } => {
            tracing::warn!("graceful shutdown timed out");
            Ok(())
        }
    }
}

async fn serve(
    cli: &Cli,
    ready: watch::Receiver<bool>,
    registry: Arc<Registry>,
    token: CancellationToken,
) -> anyhow::Result<()> {
    // Joined rather than raced, so that a stop waits for both servers to close their connections.
    tokio::try_join!(
        serve_api(cli, ready, token.clone().cancelled_owned()),
        serve_metrics(cli, registry, token.cancelled_owned()),
    )?;

    Ok(())
}

async fn serve_api(
    cli: &Cli,
    ready: watch::Receiver<bool>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    let address = SocketAddr::new(cli.http_address, cli.http_port);
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("failed to listen on {address}"))?;
    tracing::info!(%address, "serving HTTP");

    axum::serve(listener, api::router(ready))
        .with_graceful_shutdown(shutdown)
        .await
        .context("the HTTP server failed")
}

async fn serve_metrics(
    cli: &Cli,
    registry: Arc<Registry>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    let address = SocketAddr::new(cli.metrics_address, cli.metrics_port);
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("failed to listen on {address}"))?;
    tracing::info!(%address, "serving metrics");

    axum::serve(listener, metrics::router(registry))
        .with_graceful_shutdown(shutdown)
        .await
        .context("the metrics server failed")
}

async fn monitor(cli: &Cli, readiness: watch::Sender<bool>) -> anyhow::Result<()> {
    let interval = Duration::from_secs(cli.check_interval_seconds);

    let chain = Chain::connect(&cli.rpc).await?;
    let network = Network::new(chain.genesis_hash(), &cli.bootnodes).await?;

    let network_stopped = network.stopped();

    let work = async {
        network.join().await?;
        let validator_set = chain.current_validator_set().await?;
        readiness.send_replace(true);
        service::run(chain, network, validator_set, interval).await
    };

    tokio::select! {
        result = work => result,
        _ = network_stopped => bail!("the network event loop stopped"),
    }
}

/// The future ends on SIGTERM or Ctrl+C. In a container the monitor is PID 1, which gets no
/// signal it has no handler for.
fn shutdown_signal() -> anyhow::Result<impl Future<Output = ()>> {
    let mut terminate = signal(SignalKind::terminate()).context("failed to listen for SIGTERM")?;
    let mut interrupt = signal(SignalKind::interrupt()).context("failed to listen for SIGINT")?;

    Ok(async move {
        let name = tokio::select! {
            _ = terminate.recv() => "SIGTERM",
            _ = interrupt.recv() => "SIGINT",
        };
        tracing::info!(signal = %name, "stopping");
    })
}

/// `RUST_LOG` sets the levels, and without it the level is `info`.
fn init_logging() {
    let filter = EnvFilter::builder()
        .with_default_directive(LevelFilter::INFO.into())
        .from_env_lossy();

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_ansi(io::stdout().is_terminal())
        .init();
}

/// The error chain without the causes the message already contains: a subxt error
/// repeats its source in its own text.
fn message(err: &anyhow::Error) -> String {
    let mut message = String::new();
    for cause in err.chain().map(ToString::to_string) {
        if !message.contains(&cause) {
            if !message.is_empty() {
                message.push_str(": ");
            }
            message.push_str(&cause);
        }
    }
    message
}
