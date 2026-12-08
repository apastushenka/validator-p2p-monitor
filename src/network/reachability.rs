use prometheus_client::encoding::EncodeLabelValue;

use super::backoff::BackoffReason;

/// Whether a node takes connections, or how far a dial to it got. Several addresses take the
/// greatest value among them, so the order of the variants matters.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, derive_more::Display, EncodeLabelValue,
)]
#[display(rename_all = "snake_case")]
pub enum Reachability {
    /// No valid record, or no TCP address in it to dial.
    NotPublished,
    /// The record has addresses to dial, but only private ones.
    OnlyPrivate,
    /// A router on the way reported the host unreachable.
    NoRoute,
    /// The port did not answer in time.
    NoAnswer,
    /// Nothing listens on the port, or a firewall rejects the connection.
    Refused,
    /// TCP connected, but a handshake failed: TLS, WebSocket, noise or yamux.
    HandshakeFailed,
    /// A node answered, but with a peer id other than the record's.
    WrongPeerId,
    /// The dial ended before it could tell anything about the node.
    NotChecked,
    /// A connection came up at some address.
    Reachable,
}

impl Reachability {
    pub const MIN: Self = Self::NotPublished;
}

impl From<BackoffReason> for Reachability {
    fn from(reason: BackoffReason) -> Self {
        match reason {
            BackoffReason::Timeout => Self::NoAnswer,
            BackoffReason::ConnectionRefused => Self::Refused,
            BackoffReason::HostUnreachable => Self::NoRoute,
        }
    }
}
