//! The monitor's node in the chain's p2p network.
//!
//! One swarm does all of it, as libp2p intends: a swarm is a node with one peer id, so each
//! protocol becomes a field of [`Behaviour`] rather than a swarm of its own. [`EventLoop`] owns
//! the swarm and runs for as long as the monitor does; the rest of the monitor reaches it
//! through [`Network`], one command per network operation.

mod backoff;
mod dht;
mod dial_error;
mod dial_filter;
mod event_loop;
mod probe;
mod reachability;

use std::{str::FromStr, sync::Mutex, time::Duration};

use anyhow::Context;
use libp2p::{
    Multiaddr, PeerId, Swarm, Transport,
    core::{
        muxing::StreamMuxerBox,
        transport::{Boxed, timeout::TransportTimeout},
        upgrade::Version,
    },
    dns, identify,
    identity::{Keypair, PublicKey},
    kad::{self, QueryResult, QueryStats, RecordKey, store::MemoryStore},
    metrics::{BandwidthTransport, Metrics},
    noise,
    swarm::{DialError, NetworkBehaviour},
    tcp, websocket, yamux,
};
use prometheus_client::registry::Registry;
use tokio::sync::{mpsc, oneshot};

use self::{backoff::Backoff, event_loop::EventLoop};
pub use self::{
    dht::{Bootnode, RecordLookup},
    reachability::{Reachability, ReachabilityKind},
};

const STOPPED: &str = "the network event loop stopped";

/// The same as Substrate nodes announce.
const PROTOCOL_VERSION: &str = "/substrate/1.0";

/// Lets node operators tell the monitor apart: a Substrate node logs the identify info of each
/// peer at the trace level of `sub-libp2p`.
const AGENT_VERSION: &str = concat!(env!("CARGO_PKG_NAME"), "/", env!("CARGO_PKG_VERSION"));

/// libp2p-tcp has no connect timeout of its own.
const TCP_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// The swarm starts this timeout for all addresses of a peer at once but dials only
/// `dial_concurrency_factor` of them at a time, 8 by default, so it lets six waves of TCP connect
/// timeouts run out and the backoff see each dead address.
const DIAL_TIMEOUT: Duration = Duration::from_secs(6 * TCP_CONNECT_TIMEOUT.as_secs());

#[derive(Clone)]
pub struct Network {
    commands_tx: mpsc::Sender<Command>,
    local_peer_id: PeerId,
}

impl Network {
    /// Start the monitor's node in the background, as a DHT client, which neither stores records
    /// nor answers queries.
    pub async fn new(
        node_key: Option<&NodeKey>,
        genesis_hash: [u8; 32],
        bootnodes: &[Bootnode],
        dial_backoff: Duration,
        registry: &Mutex<Registry>,
    ) -> anyhow::Result<Self> {
        // Boot nodes stay dialable, so that the monitor finds its way back after an outage.
        let backoff = Backoff::new(
            dial_backoff,
            bootnodes.iter().map(|bootnode| bootnode.peer_id).collect(),
            registry
                .lock()
                .expect("nothing panics while the registry is locked")
                .sub_registry_with_prefix(crate::METRICS_PREFIX),
        );

        let metrics = Metrics::new(
            &mut registry
                .lock()
                .expect("nothing panics while the registry is locked"),
        );

        let swarm = swarm(node_key, genesis_hash, bootnodes, &backoff, registry).await?;
        let local_peer_id = *swarm.local_peer_id();

        let (commands_tx, commands_rx) = mpsc::channel(1);
        tokio::spawn(EventLoop::new(swarm, backoff, commands_rx, metrics).run());

        Ok(Self { commands_tx, local_peer_id })
    }

    /// Ends once the event loop has stopped, whether it returned or panicked: either way it drops
    /// the receiving end of the commands.
    pub fn stopped(&self) -> impl Future<Output = ()> + 'static {
        let commands_tx = self.commands_tx.clone();
        async move { commands_tx.closed().await }
    }

    async fn send(&self, command: Command) -> anyhow::Result<()> {
        self.commands_tx.send(command).await.ok().context(STOPPED)
    }
}

#[derive(Clone)]
pub struct NodeKey(Keypair);

impl FromStr for NodeKey {
    type Err = String;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let mut secret = [0; 32];
        hex::decode_to_slice(input.strip_prefix("0x").unwrap_or(input), &mut secret)
            .map_err(|_| "expected 32 bytes in hex, with or without 0x".to_string())?;
        let keypair = Keypair::ed25519_from_bytes(&mut secret)
            .expect("any 32 bytes are an ed25519 secret key");

        Ok(Self(keypair))
    }
}

#[derive(NetworkBehaviour)]
struct Behaviour {
    identify: identify::Behaviour,
    kademlia: kad::Behaviour<MemoryStore>,
}

/// Each command that starts a query carries the channel that the query's events go to. The
/// channel is unbounded, as the event loop cannot wait for room in it, but a query sends no more
/// events than the peers it asks, plus its end.
enum Command {
    GetClosestPeers {
        key: PeerId,
        progress_tx: mpsc::UnboundedSender<Progress>,
    },
    GetRecord {
        key: RecordKey,
        progress_tx: mpsc::UnboundedSender<Progress>,
    },
    Probe {
        peer_id: PeerId,
        addresses: Vec<Multiaddr>,
        dial_tx: oneshot::Sender<DialResult>,
    },
}

/// The info is `None` when the peer took the connection but did not identify itself.
type DialResult = Result<Option<identify::Info>, DialError>;

/// One event of a running query, as the event loop forwards it to whoever started the query.
struct Progress {
    result: QueryResult,
    stats: QueryStats,
    last: bool,
}

async fn swarm(
    node_key: Option<&NodeKey>,
    genesis_hash: [u8; 32],
    bootnodes: &[Bootnode],
    backoff: &Backoff,
    registry: &Mutex<Registry>,
) -> anyhow::Result<Swarm<Behaviour>> {
    let keypair = node_key.map_or_else(Keypair::generate_ed25519, |key| key.0.clone());

    let mut registry = registry
        .lock()
        .expect("nothing panics while the registry is locked");
    let monitor_registry = registry.sub_registry_with_prefix(crate::METRICS_PREFIX);
    let filter_metrics = dial_filter::Metrics::new(monitor_registry);

    let transport = transport(&keypair, backoff, &filter_metrics, &mut registry)?;
    let local_peer_id = keypair.public().to_peer_id();
    let behaviour = Behaviour {
        identify: identify(keypair.public()),
        kademlia: dht::kademlia(local_peer_id, genesis_hash, bootnodes),
    };

    // Not built with `SwarmBuilder`: its wrappers would hide our error type from the probe.
    Ok(Swarm::new(
        transport,
        behaviour,
        local_peer_id,
        libp2p::swarm::Config::with_tokio_executor(),
    ))
}

fn identify(key: PublicKey) -> identify::Behaviour {
    let config = identify::Config::new(PROTOCOL_VERSION.to_string(), key)
        .with_agent_version(AGENT_VERSION.to_string());

    identify::Behaviour::new(config)
}

fn transport(
    key: &Keypair,
    backoff: &Backoff,
    metrics: &dial_filter::Metrics,
    registry: &mut Registry,
) -> anyhow::Result<Boxed<(PeerId, StreamMuxerBox)>> {
    // Search domains would turn an empty answer for a name into an NXDOMAIN.
    let (system, resolver_options) = hickory_resolver::system_conf::read_system_conf()
        .context("read the system DNS configuration")?;
    let resolver_config = dns::ResolverConfig::from_name_servers(system.name_servers);

    // DNS sits above the handshake, as in libp2p's builder: when a resolved address takes the TCP
    // connection but fails the handshake, DNS goes on to the next one.
    let plain = dns::tokio::Transport::custom(
        tcp_transport(backoff.clone(), metrics.clone())
            .upgrade(Version::V1Lazy)
            .authenticate(noise::Config::new(key)?)
            .multiplex(yamux::Config::default()),
        resolver_config.clone(),
        resolver_options.clone(),
    );

    // A node listens on WebSocket instead of plain TCP unless it is a validator or sets
    // --listen-addr, and a validator may set a WebSocket address there too. WebSocket needs DNS
    // under it rather than above, as TLS takes the host name of a /dns address.
    let websocket = websocket::Config::new(dns::tokio::Transport::custom(
        tcp_transport(backoff.clone(), metrics.clone()),
        resolver_config,
        resolver_options,
    ))
    .upgrade(Version::V1Lazy)
    .authenticate(noise::Config::new(key)?)
    .multiplex(yamux::Config::default());

    // The timeout goes under `dial_error::Error`, so that the swarm sees only our error type.
    let websocket = TransportTimeout::new(websocket, DIAL_TIMEOUT)
        .map(|(peer_id, muxer), _| (peer_id, StreamMuxerBox::new(muxer)))
        .map_err(dial_error::Error::new);

    let plain = TransportTimeout::new(plain, DIAL_TIMEOUT)
        .map(|(peer_id, muxer), _| (peer_id, StreamMuxerBox::new(muxer)))
        .map_err(dial_error::Error::new);

    let transport = websocket
        .or_transport(plain)
        .map(|either, _| either.into_inner())
        .map_err(|either| either.into_inner());

    Ok(BandwidthTransport::new(transport, registry)
        .map(|(peer_id, muxer), _| (peer_id, StreamMuxerBox::new(muxer)))
        .boxed())
}

/// Peers announce their loopback and private addresses too, and a dial to one of those reaches
/// this machine or its network, so only global addresses are dialed. The filter sits under DNS
/// and over the connect timeout, so it sees resolved addresses and timeouts.
fn tcp_transport(
    backoff: Backoff,
    metrics: dial_filter::Metrics,
) -> dial_filter::Transport<TransportTimeout<tcp::tokio::Transport>> {
    dial_filter::Transport::new(
        TransportTimeout::with_outgoing_timeout(
            tcp::tokio::Transport::new(tcp::Config::default()),
            TCP_CONNECT_TIMEOUT,
        ),
        backoff,
        metrics,
    )
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, io::ErrorKind, net::TcpListener, sync::Mutex, time::Duration};

    use libp2p::{
        Multiaddr, PeerId, Swarm,
        core::transport::timeout::TransportTimeoutError,
        futures::StreamExt,
        swarm::{SwarmEvent, dial_opts::DialOpts},
    };
    use prometheus_client::registry::Registry;

    use super::{Backoff, Behaviour, NodeKey, Reachability, dial_error::DialFailure};

    /// Test 1 of RFC 8032, with the peer id of its public key computed outside libp2p.
    const SECRET: &str = "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60";
    const PEER_ID: &str = "12D3KooWQK1wnefoLrcVHbbnf5tLzbopUd3K3bFAoJpA7YJgL5pV";

    fn peer_id(key: &str) -> Result<String, String> {
        key.parse::<NodeKey>()
            .map(|key| key.0.public().to_peer_id().to_string())
    }

    #[test]
    fn node_key_gives_peer_id_of_its_public_key() {
        assert_eq!(peer_id(SECRET).unwrap(), PEER_ID);
    }

    #[test]
    fn node_key_takes_0x_prefix() {
        assert_eq!(peer_id(&format!("0x{SECRET}")).unwrap(), PEER_ID);
    }

    #[test]
    fn node_key_of_wrong_length_is_rejected() {
        assert!(peer_id(&SECRET[2..]).is_err());
        assert!(peer_id(&format!("{SECRET}00")).is_err());
    }

    #[test]
    fn node_key_that_is_not_hex_is_rejected() {
        assert!(peer_id(&SECRET.replace('9', "g")).is_err());
    }

    #[tokio::test]
    async fn service_on_loopback_gets_no_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();

        let backoff = backoff();
        let mut swarm = swarm(&backoff).await;
        for address in [
            format!("/ip4/127.0.0.1/tcp/{port}"),
            format!("/ip4/127.0.0.1/tcp/{port}/ws"),
            format!("/ip4/8.8.8.8/ip4/127.0.0.1/tcp/{port}"),
        ] {
            swarm.dial(address.parse::<Multiaddr>().unwrap()).unwrap();
        }

        let mut failed = 0;
        while failed < 3 {
            match swarm.select_next_some().await {
                SwarmEvent::OutgoingConnectionError { .. } => failed += 1,
                SwarmEvent::ConnectionEstablished { endpoint, .. } => {
                    panic!("connected to {}", endpoint.get_remote_address())
                }
                _ => {}
            }
        }

        let accepted = listener.accept().map(|(_, peer)| peer);
        assert!(
            accepted
                .as_ref()
                .is_err_and(|err| err.kind() == ErrorKind::WouldBlock),
            "{accepted:?}"
        );
    }

    #[tokio::test]
    async fn a_bypass_covers_every_form_of_an_address() {
        let backoff = backoff();
        let mut swarm = swarm(&backoff).await;

        // libp2p-tcp refuses port 0 without dialing, so an address that passes the filter fails at
        // once and never reaches the network. Unless resolv.conf sets ndots above 4, the resolver
        // returns an IP given as a name without asking DNS.
        let socket: Multiaddr = "/ip4/1.2.3.4/tcp/0".parse().unwrap();
        backoff.on_dial_result::<()>(&socket, &Err(TransportTimeoutError::Timeout));
        let addresses = [
            "/ip4/1.2.3.4/tcp/0",
            "/ip4/1.2.3.4/tcp/0/ws",
            "/dns/1.2.3.4/tcp/0",
        ];
        let peer = PeerId::random();

        for address in addresses {
            assert_eq!(
                dial(&mut swarm, peer, address).await,
                Reachability::ConnectionTimeout,
                "{address}"
            );
        }

        let _bypass = backoff.bypass(peer);
        for address in addresses {
            assert_eq!(
                dial(&mut swarm, peer, address).await,
                Reachability::Unknown,
                "{address}"
            );
        }
    }

    fn backoff() -> Backoff {
        Backoff::new(
            Duration::from_secs(600),
            HashSet::new(),
            &mut Registry::default(),
        )
    }

    async fn swarm(backoff: &Backoff) -> Swarm<Behaviour> {
        super::swarm(
            None,
            [0; 32],
            &[],
            backoff,
            &Mutex::new(Registry::default()),
        )
        .await
        .unwrap()
    }

    async fn dial(swarm: &mut Swarm<Behaviour>, peer: PeerId, address: &str) -> Reachability {
        let opts = DialOpts::peer_id(peer)
            .addresses(vec![address.parse().unwrap()])
            .build();
        swarm.dial(opts).unwrap();

        loop {
            if let SwarmEvent::OutgoingConnectionError { error, .. } =
                swarm.select_next_some().await
            {
                return error.reachability();
            }
        }
    }
}
