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
}

impl<T> libp2p::Transport for Transport<T>
where
    T: libp2p::Transport<Error = ConnectError> + Unpin,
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
        let backoff = self.backoff.clone();
        let address = addr.clone();
        let dial = self
            .inner
            .dial(addr, opts)
            .map_err(|error| error.map(Error::Connect))?;

        Ok(dial
            .inspect(move |result| backoff.on_dial_result(&address, result))
            .map_err(Error::Connect)
            .boxed())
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
    skipped: Family<SkipLabels, Counter>,
}

impl Metrics {
    pub fn new(registry: &mut Registry) -> Self {
        let skipped = Family::default();
        // Every reason shows from the start, at zero, rather than after its first skipped dial.
        for reason in SkipReason::iter() {
            skipped.get_or_create_owned(&SkipLabels { reason });
        }
        registry.sub_registry_with_prefix("dial_filter").register(
            "skipped",
            "Dials skipped before they reach the network, by reason",
            skipped.clone(),
        );
        Self { skipped }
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
    use std::{collections::HashSet, time::Duration};

    use libp2p::{
        Multiaddr, Transport as _,
        core::{
            Endpoint,
            transport::{
                DialOpts, PortUse, TransportError,
                dummy::DummyTransport,
                timeout::{TransportTimeout, TransportTimeoutError},
            },
        },
    };
    use prometheus_client::registry::Registry;

    use super::{Backoff, BackoffReason, Error, Metrics, Transport};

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
        let opts = DialOpts {
            role: Endpoint::Dialer,
            port_use: PortUse::New,
        };

        assert!(matches!(
            transport.dial(address, opts),
            Err(TransportError::Other(Error::BackedOff(
                BackoffReason::ConnectionTimeout
            )))
        ));
    }
}
