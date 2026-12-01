//! Addresses that failed to answer recently, which the dial filter does not dial again.

use std::{
    collections::{HashMap, HashSet},
    io,
    net::SocketAddr,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use libp2p::{Multiaddr, PeerId, core::transport::timeout::TransportTimeoutError};
use tokio::time::Instant;

use crate::address::{peer_id, socket_addr};

const SWEEP_INTERVAL: Duration = Duration::from_secs(60);

pub type ConnectError = TransportTimeoutError<io::Error>;

/// Keyed by IP and port: a silent port is dead for any peer id.
#[derive(Clone)]
pub struct Backoff {
    duration: Duration,
    exempt: Arc<HashSet<PeerId>>,
    state: Arc<Mutex<State>>,
}

struct State {
    backed_off_until: HashMap<SocketAddr, Instant>,
    last_sweep: Instant,
}

impl Backoff {
    pub fn new(duration: Duration, exempt: HashSet<PeerId>) -> Self {
        Self {
            duration,
            exempt: Arc::new(exempt),
            state: Arc::new(Mutex::new(State::new())),
        }
    }

    pub fn is_backed_off(&self, address: &Multiaddr) -> bool {
        let Some(socket) = self.tracked(address) else {
            return false;
        };

        self.lock()
            .backed_off_until
            .get(&socket)
            .is_some_and(|until| Instant::now() < *until)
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
                if let Some(reason) = Reason::from_error(error) {
                    state.add(socket, reason, now + self.duration);
                }
            }
        }
        state.sweep(now);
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

impl State {
    fn new() -> Self {
        Self {
            backed_off_until: HashMap::new(),
            last_sweep: Instant::now(),
        }
    }

    fn add(&mut self, socket: SocketAddr, reason: Reason, until: Instant) {
        self.backed_off_until.insert(socket, until);
        tracing::debug!(address = %socket, ?reason, "backed off from a failed address");
    }

    fn clear(&mut self, socket: SocketAddr) {
        if self.backed_off_until.remove(&socket).is_some() {
            tracing::debug!(address = %socket, "cleared the backoff of an address that answered");
        }
    }

    fn sweep(&mut self, now: Instant) {
        if now - self.last_sweep >= SWEEP_INTERVAL {
            self.backed_off_until.retain(|_, until| now < *until);
            self.last_sweep = now;
        }
    }
}

#[derive(Debug, PartialEq)]
enum Reason {
    Timeout,
    ConnectionRefused,
    HostUnreachable,
}

impl Reason {
    /// `None` for failures on this machine's side, such as a missing route.
    fn from_error(error: &ConnectError) -> Option<Self> {
        match error {
            TransportTimeoutError::Timeout => Some(Self::Timeout),
            TransportTimeoutError::Other(error) => match error.kind() {
                io::ErrorKind::ConnectionRefused => Some(Self::ConnectionRefused),
                io::ErrorKind::HostUnreachable => Some(Self::HostUnreachable),
                _ => None,
            },
            TransportTimeoutError::TimerError(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, io, time::Duration};

    use libp2p::{Multiaddr, PeerId, core::transport::timeout::TransportTimeoutError};

    use super::{Backoff, ConnectError, Reason};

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
        let backoff = Backoff::new(DURATION, HashSet::new());
        let address = multiaddr(ADDRESS);
        backoff.on_dial_result(&address, &timed_out());
        assert!(backoff.is_backed_off(&address));

        tokio::time::advance(DURATION - Duration::from_secs(1)).await;
        assert!(backoff.is_backed_off(&address));

        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(!backoff.is_backed_off(&address));
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_clears_the_backoff() {
        let backoff = Backoff::new(DURATION, HashSet::new());
        let address = multiaddr(ADDRESS);
        backoff.on_dial_result(&address, &timed_out());
        backoff.on_dial_result(&address, &Ok(()));
        assert!(!backoff.is_backed_off(&address));
    }

    #[test]
    fn only_failures_of_the_remote_side_count() {
        assert_eq!(
            Reason::from_error(&TransportTimeoutError::Timeout),
            Some(Reason::Timeout)
        );
        assert_eq!(
            Reason::from_error(&io_error(io::ErrorKind::ConnectionRefused)),
            Some(Reason::ConnectionRefused)
        );
        assert_eq!(
            Reason::from_error(&io_error(io::ErrorKind::HostUnreachable)),
            Some(Reason::HostUnreachable)
        );
        assert_eq!(
            Reason::from_error(&io_error(io::ErrorKind::NetworkUnreachable)),
            None
        );
    }

    #[tokio::test]
    async fn exempt_peers_are_never_backed_off() {
        let exempt = PeerId::random();
        let backoff = Backoff::new(DURATION, HashSet::from([exempt]));
        let address = multiaddr(&format!("{ADDRESS}/p2p/{exempt}"));
        backoff.on_dial_result(&address, &timed_out());
        assert!(!backoff.is_backed_off(&address));

        backoff.on_dial_result(
            &multiaddr(&format!("{ADDRESS}/p2p/{}", PeerId::random())),
            &timed_out(),
        );
        assert!(!backoff.is_backed_off(&address));
    }

    #[tokio::test]
    async fn forms_of_an_address_share_a_backoff() {
        let backoff = Backoff::new(DURATION, HashSet::new());
        backoff.on_dial_result(
            &multiaddr(&format!("{ADDRESS}/p2p/{}", PeerId::random())),
            &timed_out(),
        );
        assert!(backoff.is_backed_off(&multiaddr(ADDRESS)));
        assert!(backoff.is_backed_off(&multiaddr(&format!("{ADDRESS}/p2p/{}", PeerId::random()))));
    }
}
