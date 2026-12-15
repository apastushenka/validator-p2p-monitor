//! The command line: every parameter of the monitor is a flag.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use clap::Parser;

use crate::network::{Bootnode, NodeKey};

#[derive(Parser)]
#[command(version)]
pub struct Cli {
    /// RPC endpoint of a node of the chain: wss, or ws on localhost.
    #[arg(long, value_name = "URL")]
    pub rpc: String,

    /// Boot nodes of the chain's network, as in the node's own --bootnodes: multiaddresses
    /// that end in /p2p/<peer id>, such as the bootNodes of the chain spec.
    #[arg(long, value_name = "ADDR", num_args = 1.., required = true)]
    pub bootnodes: Vec<Bootnode>,

    /// Secret ed25519 key of the monitor's node, as in the node's own --node-key: 32 bytes in
    /// hex, with or without 0x. Without it, the peer id changes at every start.
    #[arg(long, value_name = "HEX")]
    pub node_key: Option<NodeKey>,

    /// How often each validator is checked, in seconds, from 120 to 3600 (an hour). After the
    /// start, the first check of every validator begins within one interval.
    #[arg(
        long,
        value_name = "SECONDS",
        default_value_t = 600,
        value_parser = clap::value_parser!(u64).range(120..=3600),
    )]
    pub check_interval_seconds: u64,

    /// How many of the first addresses in a validator's record to dial, from 10 to 32. A node
    /// takes as many from the record: 16 since polkadot-sdk stable2412, 10 before it.
    #[arg(
        long,
        value_name = "COUNT",
        default_value_t = 16,
        value_parser = clap::value_parser!(u8).range(10..=32),
    )]
    pub max_addresses_per_record: u8,

    /// IP address that the HTTP server listens on.
    #[arg(long, value_name = "IP", default_value_t = IpAddr::V6(Ipv6Addr::UNSPECIFIED))]
    pub http_address: IpAddr,

    /// Port that the HTTP server listens on.
    #[arg(long, value_name = "PORT", default_value_t = 8080)]
    pub http_port: u16,

    /// IP address that the metrics server listens on.
    #[arg(long, value_name = "IP", default_value_t = IpAddr::V4(Ipv4Addr::LOCALHOST))]
    pub metrics_address: IpAddr,

    /// Port that the metrics server listens on.
    #[arg(long, value_name = "PORT", default_value_t = 8615)]
    pub metrics_port: u16,
}

/// Parse the process arguments, or exit with clap's own message and status.
///
/// Keeping this here rather than calling `Cli::parse()` from `main` is what confines
/// the argument parser to this module: nothing else in the crate names clap.
pub fn parse() -> Cli {
    Cli::parse()
}
