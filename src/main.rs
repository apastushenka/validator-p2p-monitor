mod account;
mod address;
mod chain;
mod cli;
mod monitor;
mod network;
mod record;
mod server;

use std::{
    io::{self, IsTerminal},
    process::ExitCode,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, bail};
use prometheus_client::registry::Registry;
use tokio::{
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

const METRICS_PREFIX: &str = "validator_p2p";

#[tokio::main]
async fn main() -> ExitCode {
    init_logging();
    raise_open_file_limit();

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
    let (readiness_tx, readiness_rx) = watch::channel(false);
    let registry = Arc::new(Mutex::new(Registry::default()));

    tokio::select! {
        result = server::serve(&cli, readiness_rx, registry.clone(), token.clone()) => result,
        result = run_monitor(&cli, readiness_tx, &registry) => result,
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

async fn run_monitor(
    cli: &Cli,
    readiness_tx: watch::Sender<bool>,
    registry: &Mutex<Registry>,
) -> anyhow::Result<()> {
    let interval = Duration::from_secs(cli.check_interval_seconds);

    let chain = Chain::connect(&cli.rpc).await?;
    let network = Network::new(
        cli.node_key.as_ref(),
        chain.genesis_hash(),
        &cli.bootnodes,
        interval,
        registry,
    )
    .await?;

    let network_stopped = network.stopped();

    let work = async {
        network.join().await?;
        let validator_set = chain.current_validator_set().await?;
        readiness_tx.send_replace(true);
        monitor::run(
            chain,
            network,
            validator_set,
            interval,
            usize::from(cli.max_addresses_per_record),
            registry,
        )
        .await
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

/// Docker and systemd set the soft limit to 1024, which the dials on a large network outgrow.
fn raise_open_file_limit() {
    match fdlimit::raise_fd_limit() {
        Ok(fdlimit::Outcome::LimitRaised { from, to }) => {
            tracing::info!(from, to, "set the open file limit to the hard limit");
        }
        Ok(fdlimit::Outcome::Unsupported) => {}
        Err(err) => tracing::warn!(%err, "failed to raise the open file limit"),
    }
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
