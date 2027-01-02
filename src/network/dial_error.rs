//! Classifies dial errors by how far the dial got.

use std::{error, io};

use either::Either;
use libp2p::{
    core::transport::{TransportError, timeout::TransportTimeoutError},
    dns,
    swarm::DialError,
    websocket,
};
use strum::IntoDiscriminant;

use super::{Reachability, backoff::BackoffReason, dial_filter};

/// A transport's error with its reachability. It is classified in `transport()`, before boxing
/// hides the error's type.
#[derive(Debug, thiserror::Error)]
#[error("{reachability:?}: {source}")]
pub struct Error {
    reachability: Reachability,
    source: Box<dyn error::Error + Send + Sync>,
}

impl Error {
    pub fn new<E>(error: E) -> Self
    where
        E: DialFailure + error::Error + Send + Sync + 'static,
    {
        Self {
            reachability: error.reachability(),
            source: Box::new(error),
        }
    }
}

pub trait DialFailure {
    fn reachability(&self) -> Reachability;
}

impl DialFailure for DialError {
    fn reachability(&self) -> Reachability {
        match self {
            Self::Transport(errors) => errors
                .iter()
                .map(|(_, error)| transport_error_reachability(error))
                .max_by_key(Reachability::discriminant)
                .unwrap_or(Reachability::Unknown),
            Self::WrongPeerId { .. } => Reachability::WrongPeerId,
            Self::LocalPeerId { .. }
            | Self::NoAddresses
            | Self::DialPeerConditionFalse(_)
            | Self::Aborted
            | Self::Denied { .. } => Reachability::Unknown,
        }
    }
}

impl<E: DialFailure> DialFailure for TransportTimeoutError<E> {
    fn reachability(&self) -> Reachability {
        match self {
            // TCP connect has its own, shorter timeout, so the overall one fires only on a
            // stalled handshake or on an address the swarm never got to dial.
            Self::Timeout | Self::TimerError(_) => Reachability::Unknown,
            Self::Other(error) => error.reachability(),
        }
    }
}

impl DialFailure for dial_filter::Error {
    fn reachability(&self) -> Reachability {
        match self {
            Self::Connect(error) => match BackoffReason::from_error(error) {
                Some(reason) => reason.into(),
                None => Reachability::Unknown,
            },
            Self::BackedOff(reason) => (*reason).into(),
        }
    }
}

impl<E: DialFailure> DialFailure for dns::Error<E> {
    fn reachability(&self) -> Reachability {
        match self {
            Self::Transport(error) => error.reachability(),
            Self::Dial(errors) => errors
                .iter()
                .map(DialFailure::reachability)
                .max_by_key(Reachability::discriminant)
                .unwrap_or(Reachability::Unknown),
            Self::ResolveError(error) => {
                // The name does not exist, or it has no records of the family.
                if error.is_no_records_found() {
                    Reachability::NoPublicAddresses
                } else {
                    Reachability::Unknown
                }
            }
            // MultiaddrNotSupported is either a private IP or an address TCP cannot dial.
            Self::MultiaddrNotSupported(_) | Self::TooManyLookups => Reachability::Unknown,
        }
    }
}

impl<E: DialFailure> DialFailure for websocket::error::Error<E> {
    fn reachability(&self) -> Reachability {
        match self {
            Self::Transport(error) => error.reachability(),
            Self::Tls(_)
            | Self::Handshake(_)
            | Self::TooManyRedirects
            // Only from a bad redirect.
            | Self::InvalidMultiaddr(_)
            | Self::InvalidRedirectLocation
            | Self::Base(_) => Reachability::HandshakeFailed,
        }
    }
}

/// Left is the transport's error, right the upgrade's: `authenticate` and `multiplex` chain them.
impl<T: DialFailure, U> DialFailure for Either<T, U> {
    fn reachability(&self) -> Reachability {
        match self {
            Self::Left(error) => error.reachability(),
            Self::Right(_) => Reachability::HandshakeFailed,
        }
    }
}

/// `transport()` boxes our error into an `io::Error`.
fn transport_error_reachability(error: &TransportError<io::Error>) -> Reachability {
    let TransportError::Other(error) = error else {
        return Reachability::Unknown;
    };

    error
        .get_ref()
        .and_then(|error| error.downcast_ref::<Error>())
        .map_or(Reachability::Unknown, |error| error.reachability.clone())
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, io, time::Duration};

    use either::Either;
    use libp2p::{
        Multiaddr, Transport,
        core::{
            Endpoint,
            transport::{DialOpts, PortUse, TransportError, timeout::TransportTimeoutError},
        },
        dns,
        identity::Keypair,
        swarm::DialError,
        websocket,
    };
    use prometheus_client::registry::Registry;

    use super::{DialFailure, Error};
    use crate::network::{
        Reachability,
        backoff::{Backoff, BackoffReason},
        dial_filter, transport,
    };

    fn connect_error(kind: io::ErrorKind) -> dial_filter::Error {
        dial_filter::Error::Connect(TransportTimeoutError::Other(kind.into()))
    }

    /// The error as the swarm reports it.
    fn transport_error(error: dial_filter::Error) -> (Multiaddr, TransportError<io::Error>) {
        let error = io::Error::other(Error::new(error));
        (Multiaddr::empty(), TransportError::Other(error))
    }

    #[test]
    fn tcp_failures_take_the_reason_of_the_backoff() {
        assert_eq!(
            connect_error(io::ErrorKind::HostUnreachable).reachability(),
            Reachability::HostUnreachable
        );
        assert_eq!(
            dial_filter::Error::BackedOff(BackoffReason::ConnectionTimeout).reachability(),
            Reachability::ConnectionTimeout
        );
        assert_eq!(
            connect_error(io::ErrorKind::NetworkUnreachable).reachability(),
            Reachability::Unknown
        );
    }

    #[test]
    fn name_comes_to_the_greatest_reachability_of_its_ips() {
        let refused = || dns::Error::Transport(connect_error(io::ErrorKind::ConnectionRefused));
        let timed_out =
            || dns::Error::Transport(dial_filter::Error::Connect(TransportTimeoutError::Timeout));
        let unknown = || dns::Error::Transport(connect_error(io::ErrorKind::NetworkUnreachable));

        assert_eq!(
            dns::Error::Dial(vec![refused(), timed_out()]).reachability(),
            Reachability::ConnectionRefused
        );
        assert_eq!(
            dns::Error::Dial(vec![refused(), unknown()]).reachability(),
            Reachability::Unknown
        );
    }

    #[test]
    fn websocket_failures_past_tcp_are_handshake_failures() {
        let handshake: websocket::error::Error<dns::Error<dial_filter::Error>> =
            websocket::error::Error::Handshake("bad response".into());
        assert_eq!(handshake.reachability(), Reachability::HandshakeFailed);

        let refused = websocket::error::Error::Transport(dns::Error::Transport(connect_error(
            io::ErrorKind::ConnectionRefused,
        )));
        assert_eq!(refused.reachability(), Reachability::ConnectionRefused);
    }

    #[test]
    fn upgrade_failures_are_handshake_failures() {
        let upgrade: Either<dial_filter::Error, io::Error> =
            Either::Right(io::Error::other("noise"));
        assert_eq!(upgrade.reachability(), Reachability::HandshakeFailed);

        let refused: Either<_, io::Error> =
            Either::Left(connect_error(io::ErrorKind::ConnectionRefused));
        assert_eq!(refused.reachability(), Reachability::ConnectionRefused);
    }

    #[test]
    fn dial_comes_to_the_greatest_reachability_of_its_addresses() {
        let refused = || transport_error(connect_error(io::ErrorKind::ConnectionRefused));
        let backed_off = || {
            transport_error(dial_filter::Error::BackedOff(
                BackoffReason::ConnectionTimeout,
            ))
        };

        assert_eq!(
            DialError::Transport(vec![backed_off(), refused()]).reachability(),
            Reachability::ConnectionRefused
        );
        assert_eq!(
            DialError::Transport(vec![
                refused(),
                (
                    Multiaddr::empty(),
                    TransportError::MultiaddrNotSupported(Multiaddr::empty())
                ),
            ])
            .reachability(),
            Reachability::Unknown
        );
    }

    #[test]
    fn dial_timeout_is_unknown() {
        assert_eq!(
            TransportTimeoutError::<dial_filter::Error>::Timeout.reachability(),
            Reachability::Unknown
        );
    }

    /// If `transport()` wraps our error in anything, every probe turns `Unknown`, and this test
    /// fails. Nothing is dialed: the filter refuses the backed-off address.
    #[tokio::test]
    async fn transport_error_carries_its_reachability() {
        let mut registry = Registry::default();
        let address: Multiaddr = "/ip4/1.2.3.4/tcp/30333".parse().unwrap();
        let backoff = Backoff::new(Duration::from_secs(600), HashSet::new(), &mut registry);
        let refused = TransportTimeoutError::Other(io::ErrorKind::ConnectionRefused.into());
        backoff.on_dial_result::<()>(&address, &Err(refused));
        let metrics = dial_filter::Metrics::new(&mut registry);
        let keypair = Keypair::generate_ed25519();
        let mut transport = transport(&keypair, &backoff, &metrics, &mut registry).unwrap();

        let opts = DialOpts {
            role: Endpoint::Dialer,
            port_use: PortUse::New,
        };
        let Err(error) = transport.dial(address.clone(), opts).unwrap().await else {
            panic!("the dial went through");
        };

        let error = DialError::Transport(vec![(address, TransportError::Other(error))]);
        assert_eq!(error.reachability(), Reachability::ConnectionRefused);
    }
}
