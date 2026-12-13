//! A transport that dials only global IP addresses, and not those that failed recently.
//!
//! libp2p has a global-only filter of its own, but it does not check the IP that libp2p-tcp dials.

use std::{
    pin::Pin,
    task::{Context, Poll},
};

use libp2p::{
    Multiaddr,
    core::transport::{DialOpts, ListenerId, TransportError, TransportEvent},
    futures::{FutureExt, TryFutureExt, future::BoxFuture},
};
use prometheus_client::{
    encoding::{EncodeLabelSet, EncodeLabelValue},
    metrics::{counter::Counter, family::Family},
    registry::Registry,
};
use strum::IntoEnumIterator;

use super::backoff::{Backoff, BackoffReason, ConnectError};
use crate::address::is_global;

pub struct Transport<T> {
    inner: T,
    backoff: Backoff,
    metrics: Metrics,
}

impl<T> Transport<T> {
    pub fn new(inner: T, backoff: Backoff, metrics: Metrics) -> Self {
        Self { inner, backoff, metrics }
    }

    /// A non-global address is refused as libp2p's global-only filter refuses it, and a recently
    /// failed one with its reason, so that the dial error says why it was skipped.
    fn filter(&self, addr: Multiaddr) -> Result<Multiaddr, TransportError<Error>> {
        let (skip, error) = if !is_global(&addr) {
            (
                SkipReason::NotGlobal,
                TransportError::MultiaddrNotSupported(addr),
            )
        } else if let Some(reason) = self.backoff.backed_off(&addr) {
            (
                SkipReason::Backoff,
                TransportError::Other(Error::BackedOff(reason)),
            )
        } else {
            return Ok(addr);
        };

        self.metrics
            .skipped
            .get_or_create(&SkipLabels { reason: skip })
            .inc();
        Err(error)
    }

    /// Counts the dial on its first poll, not when it is created: the swarm creates the dials to
    /// all addresses of a peer at once but polls only a few at a time, and libp2p-tcp connects on
    /// the first poll.
    async fn track_dial(
        dial: T::Dial,
        address: Multiaddr,
        backoff: Backoff,
        metrics: Metrics,
    ) -> Result<T::Output, Error>
    where
        T: libp2p::Transport<Error = ConnectError>,
    {
        metrics.dialed.inc();
        let result = dial.await;

        backoff.on_dial_result(&address, &result);
        metrics.on_dial_result(&result);

        result.map_err(Error::Connect)
    }
}

impl<T> libp2p::Transport for Transport<T>
where
    T: libp2p::Transport<Error = ConnectError> + Unpin + 'static,
    T::Output: Send + 'static,
    T::ListenerUpgrade: Send + 'static,
    T::Dial: Send + 'static,
{
    type Output = T::Output;
    type Error = Error;
    type ListenerUpgrade = BoxFuture<'static, Result<T::Output, Error>>;
    type Dial = BoxFuture<'static, Result<T::Output, Error>>;

    fn listen_on(
        &mut self,
        id: ListenerId,
        addr: Multiaddr,
    ) -> Result<(), TransportError<Self::Error>> {
        self.inner
            .listen_on(id, addr)
            .map_err(|error| error.map(Error::Connect))
    }

    fn remove_listener(&mut self, id: ListenerId) -> bool {
        self.inner.remove_listener(id)
    }

    fn dial(
        &mut self,
        addr: Multiaddr,
        opts: DialOpts,
    ) -> Result<Self::Dial, TransportError<Self::Error>> {
        let addr = self.filter(addr)?;
        let dial = self
            .inner
            .dial(addr.clone(), opts)
            .map_err(|error| error.map(Error::Connect))?;

        Ok(Self::track_dial(dial, addr, self.backoff.clone(), self.metrics.clone()).boxed())
    }

    fn poll(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<TransportEvent<Self::ListenerUpgrade, Self::Error>> {
        Pin::new(&mut self.get_mut().inner).poll(cx).map(|event| {
            event
                .map_upgrade(|upgrade| upgrade.map_err(Error::Connect).boxed())
                .map_err(Error::Connect)
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Connect(ConnectError),
    #[error("not dialed, as the address failed recently: {0}")]
    BackedOff(BackoffReason),
}

/// Shared by the filters of all transports, so that each metric is registered once.
#[derive(Clone)]
pub struct Metrics {
    dialed: Counter,
    failed: Family<FailLabels, Counter>,
    skipped: Family<SkipLabels, Counter>,
}

impl Metrics {
    pub fn new(registry: &mut Registry) -> Self {
        let dialed = Counter::default();
        let failed = Family::default();
        let skipped = Family::default();

        // Every reason shows from the start, at zero, rather than after the first dial it counts.
        for reason in FailReason::iter() {
            failed.get_or_create_owned(&FailLabels { reason });
        }
        for reason in SkipReason::iter() {
            skipped.get_or_create_owned(&SkipLabels { reason });
        }

        let registry = registry.sub_registry_with_prefix("dial_filter");
        registry.register(
            "dialed",
            "Dials that passed the filter, counted as their TCP connect starts",
            dialed.clone(),
        );
        registry.register(
            "failed",
            "Dials whose TCP connect failed, by reason",
            failed.clone(),
        );
        registry.register(
            "skipped",
            "Dials skipped before they reach the network, by reason",
            skipped.clone(),
        );

        Self { dialed, failed, skipped }
    }

    fn on_dial_result<T>(&self, result: &Result<T, ConnectError>) {
        if let Err(error) = result {
            let reason = BackoffReason::from_error(error).into();
            self.failed.get_or_create(&FailLabels { reason }).inc();
        }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct FailLabels {
    reason: FailReason,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelValue, strum::EnumIter)]
enum FailReason {
    ConnectionTimeout,
    ConnectionRefused,
    HostUnreachable,
    Other,
}

impl From<Option<BackoffReason>> for FailReason {
    fn from(reason: Option<BackoffReason>) -> Self {
        match reason {
            Some(BackoffReason::ConnectionTimeout) => Self::ConnectionTimeout,
            Some(BackoffReason::ConnectionRefused) => Self::ConnectionRefused,
            Some(BackoffReason::HostUnreachable) => Self::HostUnreachable,
            None => Self::Other,
        }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct SkipLabels {
    reason: SkipReason,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelValue, strum::EnumIter)]
enum SkipReason {
    NotGlobal,
    Backoff,
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashSet,
        io,
        pin::Pin,
        task::{Context, Poll},
        time::Duration,
    };

    use libp2p::{
        Multiaddr, Transport as _,
        core::{
            Endpoint,
            transport::{
                DialOpts, ListenerId, PortUse, TransportError, TransportEvent,
                dummy::DummyTransport,
                timeout::{TransportTimeout, TransportTimeoutError},
            },
        },
        futures::future,
    };
    use prometheus_client::registry::Registry;

    use super::{Backoff, BackoffReason, Error, FailLabels, FailReason, Metrics, Transport};

    const DIAL_OPTS: DialOpts = DialOpts {
        role: Endpoint::Dialer,
        port_use: PortUse::New,
    };

    #[tokio::test]
    async fn recently_failed_address_is_refused_with_its_reason() {
        let mut registry = Registry::default();
        let backoff = Backoff::new(Duration::from_secs(600), HashSet::new(), &mut registry);
        let address: Multiaddr = "/ip4/8.8.8.8/tcp/30333".parse().unwrap();
        backoff.on_dial_result::<()>(&address, &Err(TransportTimeoutError::Timeout));

        let inner = TransportTimeout::with_outgoing_timeout(
            DummyTransport::<()>::new(),
            Duration::from_secs(10),
        );
        let mut transport = Transport::new(inner, backoff, Metrics::new(&mut registry));

        assert!(matches!(
            transport.dial(address, DIAL_OPTS),
            Err(TransportError::Other(Error::BackedOff(
                BackoffReason::ConnectionTimeout
            )))
        ));
    }

    #[tokio::test]
    async fn dial_is_counted_once_polled_and_its_failure_by_reason() {
        let mut registry = Registry::default();
        let backoff = Backoff::new(Duration::from_secs(600), HashSet::new(), &mut registry);
        let metrics = Metrics::new(&mut registry);
        let inner = TransportTimeout::with_outgoing_timeout(Refusing, Duration::from_secs(10));
        let mut transport = Transport::new(inner, backoff, metrics.clone());
        let address: Multiaddr = "/ip4/8.8.8.8/tcp/30333".parse().unwrap();

        let dial = transport.dial(address, DIAL_OPTS).unwrap();
        assert_eq!(metrics.dialed.get(), 0);

        assert!(dial.await.is_err());
        assert_eq!(metrics.dialed.get(), 1);
        let refused = FailLabels {
            reason: FailReason::ConnectionRefused,
        };
        assert_eq!(metrics.failed.get_or_create(&refused).get(), 1);
    }

    struct Refusing;

    impl libp2p::Transport for Refusing {
        type Output = ();
        type Error = io::Error;
        type ListenerUpgrade = future::Pending<io::Result<()>>;
        type Dial = future::Ready<io::Result<()>>;

        fn listen_on(
            &mut self,
            _: ListenerId,
            addr: Multiaddr,
        ) -> Result<(), TransportError<io::Error>> {
            Err(TransportError::MultiaddrNotSupported(addr))
        }

        fn remove_listener(&mut self, _: ListenerId) -> bool {
            false
        }

        fn dial(
            &mut self,
            _: Multiaddr,
            _: DialOpts,
        ) -> Result<Self::Dial, TransportError<io::Error>> {
            Ok(future::ready(Err(io::ErrorKind::ConnectionRefused.into())))
        }

        fn poll(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<TransportEvent<Self::ListenerUpgrade, io::Error>> {
            Poll::Pending
        }
    }
}
