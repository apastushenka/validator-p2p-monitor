//! Addresses that failed to answer recently, which the dial filter does not dial again unless
//! their peer is bypassed.

use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    fmt, io,
    net::SocketAddr,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use libp2p::{Multiaddr, PeerId, core::transport::timeout::TransportTimeoutError};
use prometheus_client::{
    collector::Collector,
    encoding::{DescriptorEncoder, EncodeMetric},
    metrics::gauge::ConstGauge,
    registry::Registry,
};
use tokio::time::Instant;

use crate::address::{peer_id, socket_addr};

const SWEEP_INTERVAL: Duration = Duration::from_secs(60);

pub type ConnectError = TransportTimeoutError<io::Error>;

/// Keyed by IP and port: a silent port is dead for any peer id.
#[derive(Clone, Debug)]
pub struct Backoff {
    duration: Duration,
    exempt: Arc<HashSet<PeerId>>,
    state: Arc<Mutex<State>>,
}

impl Backoff {
    pub fn new(duration: Duration, exempt: HashSet<PeerId>, registry: &mut Registry) -> Self {
        let backoff = Self {
            duration,
            exempt: Arc::new(exempt),
            state: Arc::new(Mutex::new(State::new())),
        };

        registry
            .sub_registry_with_prefix("dial_backoff")
            .register_collector(Box::new(backoff.clone()));

        backoff
    }

    pub fn backed_off(&self, address: &Multiaddr) -> Option<BackoffReason> {
        let socket = self.tracked(address)?;
        let state = self.lock();

        if state.is_bypassed(address) {
            return None;
        }

        let (failed_at, reason) = state.failures.get(&socket)?;
        if is_recent(*failed_at, self.duration, Instant::now()) {
            return Some(*reason);
        }

        None
    }

    pub fn on_dial_result<T>(&self, address: &Multiaddr, result: &Result<T, ConnectError>) {
        let Some(socket) = self.tracked(address) else {
            return;
        };

        let now = Instant::now();
        let mut state = self.lock();
        match result {
            Ok(_) => state.clear(socket),
            Err(error) => {
                if let Some(reason) = BackoffReason::from_error(error) {
                    state.add(socket, reason, now);
                }
            }
        }
        state.sweep(now, self.duration);
    }

    /// Until the guard is dropped, the peer's addresses are not backed off. Their failures still
    /// count.
    pub fn bypass(&self, peer_id: PeerId) -> Bypass {
        Bypass::new(self.clone(), peer_id)
    }

    fn tracked(&self, address: &Multiaddr) -> Option<SocketAddr> {
        if peer_id(address).is_some_and(|peer| self.exempt.contains(&peer)) {
            return None;
        }
        socket_addr(address)
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .expect("nothing panics while the backoff is locked")
    }
}

impl Collector for Backoff {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), fmt::Error> {
        let now = Instant::now();
        let addresses = self
            .lock()
            .failures
            .values()
            .filter(|(failed_at, _)| is_recent(*failed_at, self.duration, now))
            .count();

        let gauge = ConstGauge::new(addresses);
        let metric = encoder.encode_descriptor(
            "addresses",
            "The number of addresses that failed to answer recently.",
            None,
            gauge.metric_type(),
        )?;
        gauge.encode(metric)
    }
}

/// Bypasses of one peer can overlap, so each holds a guard of its own.
pub struct Bypass {
    backoff: Backoff,
    peer_id: PeerId,
}

impl Bypass {
    fn new(backoff: Backoff, peer_id: PeerId) -> Self {
        backoff.lock().start_bypass(peer_id);

        Self { backoff, peer_id }
    }
}

impl Drop for Bypass {
    fn drop(&mut self) {
        self.backoff.lock().end_bypass(self.peer_id);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, strum::Display)]
pub enum BackoffReason {
    #[strum(to_string = "connection timeout")]
    ConnectionTimeout,
    #[strum(to_string = "connection refused")]
    ConnectionRefused,
    #[strum(to_string = "host unreachable")]
    HostUnreachable,
}

impl BackoffReason {
    /// `None` for errors that mostly come from this machine's side, such as a missing route.
    pub fn from_error(error: &ConnectError) -> Option<Self> {
        match error {
            TransportTimeoutError::Timeout => Some(Self::ConnectionTimeout),
            TransportTimeoutError::Other(error) => match error.kind() {
                io::ErrorKind::ConnectionRefused => Some(Self::ConnectionRefused),
                io::ErrorKind::HostUnreachable => Some(Self::HostUnreachable),
                // Over IPv6, a firewall rejecting the connection as prohibited.
                io::ErrorKind::PermissionDenied => Some(Self::HostUnreachable),
                // The kernel gave up on the SYN before our timeout.
                io::ErrorKind::TimedOut => Some(Self::ConnectionTimeout),
                _ => None,
            },
            TransportTimeoutError::TimerError(_) => None,
        }
    }
}

#[derive(Debug)]
struct State {
    bypasses: HashMap<PeerId, usize>,
    failures: HashMap<SocketAddr, (Instant, BackoffReason)>,
    last_sweep: Instant,
}

impl State {
    fn new() -> Self {
        Self {
            bypasses: HashMap::new(),
            failures: HashMap::new(),
            last_sweep: Instant::now(),
        }
    }

    fn is_bypassed(&self, address: &Multiaddr) -> bool {
        peer_id(address).is_some_and(|peer| self.bypasses.contains_key(&peer))
    }

    fn start_bypass(&mut self, peer_id: PeerId) {
        *self.bypasses.entry(peer_id).or_default() += 1;
    }

    fn end_bypass(&mut self, peer_id: PeerId) {
        if let Entry::Occupied(mut count) = self.bypasses.entry(peer_id) {
            *count.get_mut() -= 1;
            if *count.get() == 0 {
                count.remove();
            }
        }
    }

    fn add(&mut self, socket: SocketAddr, reason: BackoffReason, at: Instant) {
        self.failures.insert(socket, (at, reason));
        tracing::debug!(address = %socket, ?reason, "backed off from a failed address");
    }

    fn clear(&mut self, socket: SocketAddr) {
        if self.failures.remove(&socket).is_some() {
            tracing::debug!(address = %socket, "cleared the backoff of an address that answered");
        }
    }

    fn sweep(&mut self, now: Instant, duration: Duration) {
        if now - self.last_sweep >= SWEEP_INTERVAL {
            self.failures
                .retain(|_, (failed_at, _)| is_recent(*failed_at, duration, now));
            self.last_sweep = now;
        }
    }
}

fn is_recent(failed_at: Instant, duration: Duration, now: Instant) -> bool {
    now < failed_at + duration
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, io, time::Duration};

    use libp2p::{Multiaddr, PeerId, core::transport::timeout::TransportTimeoutError};
    use prometheus_client::registry::Registry;

    use super::{Backoff, BackoffReason, ConnectError};

    const DURATION: Duration = Duration::from_secs(600);
    const ADDRESS: &str = "/ip4/1.2.3.4/tcp/30333";

    fn multiaddr(text: &str) -> Multiaddr {
        text.parse().unwrap()
    }

    fn io_error(kind: io::ErrorKind) -> ConnectError {
        TransportTimeoutError::Other(kind.into())
    }

    fn timed_out() -> Result<(), ConnectError> {
        Err(TransportTimeoutError::Timeout)
    }

    #[tokio::test(start_paused = true)]
    async fn backs_off_for_the_duration() {
        let backoff = Backoff::new(DURATION, HashSet::new(), &mut Registry::default());
        let address = multiaddr(ADDRESS);
        backoff.on_dial_result(&address, &timed_out());
        assert_eq!(
            backoff.backed_off(&address),
            Some(BackoffReason::ConnectionTimeout)
        );

        tokio::time::advance(DURATION - Duration::from_secs(1)).await;
        assert_eq!(
            backoff.backed_off(&address),
            Some(BackoffReason::ConnectionTimeout)
        );

        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(backoff.backed_off(&address), None);
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_clears_the_backoff() {
        let backoff = Backoff::new(DURATION, HashSet::new(), &mut Registry::default());
        let address = multiaddr(ADDRESS);
        backoff.on_dial_result(&address, &timed_out());
        backoff.on_dial_result(&address, &Ok(()));
        assert_eq!(backoff.backed_off(&address), None);
    }

    #[tokio::test]
    async fn a_bypassed_peer_is_not_backed_off_until_its_bypasses_end() {
        let backoff = Backoff::new(DURATION, HashSet::new(), &mut Registry::default());
        let peer = PeerId::random();
        let address = multiaddr(&format!("{ADDRESS}/p2p/{peer}"));
        let first = backoff.bypass(peer);
        let second = backoff.bypass(peer);
        backoff.on_dial_result(&address, &timed_out());
        assert_eq!(backoff.backed_off(&address), None);

        drop(first);
        assert_eq!(backoff.backed_off(&address), None);

        drop(second);
        assert_eq!(
            backoff.backed_off(&address),
            Some(BackoffReason::ConnectionTimeout)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn expired_addresses_are_swept() {
        let backoff = Backoff::new(DURATION, HashSet::new(), &mut Registry::default());
        backoff.on_dial_result(&multiaddr(ADDRESS), &timed_out());

        tokio::time::advance(DURATION).await;
        backoff.on_dial_result(&multiaddr("/ip4/5.6.7.8/tcp/30333"), &Ok(()));
        assert!(backoff.lock().failures.is_empty());
    }

    #[test]
    fn only_failures_of_the_remote_side_count() {
        assert_eq!(
            BackoffReason::from_error(&TransportTimeoutError::Timeout),
            Some(BackoffReason::ConnectionTimeout)
        );
        assert_eq!(
            BackoffReason::from_error(&io_error(io::ErrorKind::ConnectionRefused)),
            Some(BackoffReason::ConnectionRefused)
        );
        assert_eq!(
            BackoffReason::from_error(&io_error(io::ErrorKind::HostUnreachable)),
            Some(BackoffReason::HostUnreachable)
        );
        assert_eq!(
            BackoffReason::from_error(&io_error(io::ErrorKind::PermissionDenied)),
            Some(BackoffReason::HostUnreachable)
        );
        assert_eq!(
            BackoffReason::from_error(&io_error(io::ErrorKind::TimedOut)),
            Some(BackoffReason::ConnectionTimeout)
        );
        assert_eq!(
            BackoffReason::from_error(&io_error(io::ErrorKind::NetworkUnreachable)),
            None
        );
    }

    #[tokio::test]
    async fn exempt_peers_are_never_backed_off() {
        let exempt = PeerId::random();
        let backoff = Backoff::new(DURATION, HashSet::from([exempt]), &mut Registry::default());
        let address = multiaddr(&format!("{ADDRESS}/p2p/{exempt}"));
        backoff.on_dial_result(&address, &timed_out());
        assert_eq!(backoff.backed_off(&address), None);

        backoff.on_dial_result(
            &multiaddr(&format!("{ADDRESS}/p2p/{}", PeerId::random())),
            &timed_out(),
        );
        assert_eq!(backoff.backed_off(&address), None);
    }

    #[tokio::test]
    async fn forms_of_an_address_share_a_backoff() {
        let backoff = Backoff::new(DURATION, HashSet::new(), &mut Registry::default());
        backoff.on_dial_result(
            &multiaddr(&format!("{ADDRESS}/p2p/{}", PeerId::random())),
            &timed_out(),
        );
        assert!(backoff.backed_off(&multiaddr(ADDRESS)).is_some());
        assert!(
            backoff
                .backed_off(&multiaddr(&format!("{ADDRESS}/p2p/{}", PeerId::random())))
                .is_some()
        );
    }
}
