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
    futures::{FutureExt, future::BoxFuture},
};
use prometheus_client::{
    encoding::{EncodeLabelSet, EncodeLabelValue},
    metrics::{counter::Counter, family::Family},
    registry::Registry,
};

use super::backoff::{Backoff, ConnectError};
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

    fn filter(&self, addr: Multiaddr) -> Result<Multiaddr, TransportError<ConnectError>> {
        let reason = if !is_global(&addr) {
            SkipReason::NotGlobal
        } else if self.backoff.backed_off(&addr).is_some() {
            SkipReason::Backoff
        } else {
            return Ok(addr);
        };

        self.metrics
            .skipped
            .get_or_create(&SkipLabels { reason })
            .inc();
        Err(TransportError::MultiaddrNotSupported(addr))
    }
}

/// Shared by the filters of all transports, so that each metric is registered once.
#[derive(Clone)]
pub struct Metrics {
    skipped: Family<SkipLabels, Counter>,
}

impl Metrics {
    pub fn new(registry: &mut Registry) -> Self {
        let skipped = Family::default();
        // Both reasons show from the start, at zero, rather than after their first skipped dial.
        for reason in [SkipReason::NotGlobal, SkipReason::Backoff] {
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

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelValue)]
enum SkipReason {
    NotGlobal,
    Backoff,
}

impl<T> libp2p::Transport for Transport<T>
where
    T: libp2p::Transport<Error = ConnectError> + Unpin,
    T::Output: Send + 'static,
    T::Dial: Send + 'static,
{
    type Output = T::Output;
    type Error = T::Error;
    type ListenerUpgrade = T::ListenerUpgrade;
    type Dial = BoxFuture<'static, Result<T::Output, T::Error>>;

    fn listen_on(
        &mut self,
        id: ListenerId,
        addr: Multiaddr,
    ) -> Result<(), TransportError<Self::Error>> {
        self.inner.listen_on(id, addr)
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
        let dial = self.inner.dial(addr, opts)?;

        Ok(dial
            .inspect(move |result| backoff.on_dial_result(&address, result))
            .boxed())
    }

    fn poll(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<TransportEvent<Self::ListenerUpgrade, Self::Error>> {
        Pin::new(&mut self.get_mut().inner).poll(cx)
    }
}
