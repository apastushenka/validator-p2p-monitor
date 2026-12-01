//! A transport that dials only global IP addresses, and not those that failed recently.
//!
//! libp2p has a global-only filter of its own, but it does not check the IP that libp2p-tcp dials.

use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use libp2p::{
    Multiaddr,
    core::transport::{DialOpts, ListenerId, TransportError, TransportEvent},
    futures::{FutureExt, future::BoxFuture},
};

use super::backoff::{Backoff, ConnectError};
use crate::address::is_global;

pub struct Transport<T> {
    inner: T,
    backoff: Arc<Backoff>,
}

impl<T> Transport<T> {
    pub fn new(inner: T, backoff: Arc<Backoff>) -> Self {
        Self { inner, backoff }
    }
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
        if !is_global(&addr) || self.backoff.is_backed_off(&addr) {
            return Err(TransportError::MultiaddrNotSupported(addr));
        }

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
