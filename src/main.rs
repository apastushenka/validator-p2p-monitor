mod account;
mod address;
mod chain;
mod check;
mod cli;
mod network;
mod record;
mod service;

use std::{
    io::{self, IsTerminal},
    net::SocketAddr,
    process::ExitCode,
    time::Duration,
};

use anyhow::{Context, bail};
use axum::Router;
use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
};
use tracing_subscriber::{EnvFilter, filter::LevelFilter};

use crate::{chain::Chain, cli::Cli, network::Network};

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

    tokio::select! {
        result = serve(&cli, shutdown) => result,
        result = monitor(&cli) => result,
    }
}

async fn serve(
    cli: &Cli,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    let address = SocketAddr::new(cli.http_address, cli.http_port);
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("failed to listen on {address}"))?;
    tracing::info!(%address, "serving HTTP");

    axum::serve(listener, Router::new())
        .with_graceful_shutdown(shutdown)
        .await
        .context("the HTTP server failed")
}

async fn monitor(cli: &Cli) -> anyhow::Result<()> {
    let interval = Duration::from_secs(cli.check_interval_seconds);

    let chain = Chain::connect(&cli.rpc).await?;
    let network = Network::new(chain.genesis_hash(), &cli.bootnodes).await?;

    let network_stopped = network.stopped();

    let work = async {
        network.join().await?;
        service::run(chain, network, interval).await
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
