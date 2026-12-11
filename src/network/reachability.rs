use prometheus_client::encoding::EncodeLabelValue;

use super::backoff::BackoffReason;

/// Whether a node takes connections, how far a dial to it got, or why it was not dialed. Several
/// addresses take the greatest value among them, so the order of the variants matters.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, EncodeLabelValue, strum::EnumIter)]
pub enum Reachability {
    /// No valid record, or no TCP address in it to dial. A DNS name counts only if it resolves to an
    /// IP of the family.
    NoPublishedAddresses,
    /// The record has TCP addresses, but only non-global IPs, such as 10.0.0.1 or 127.0.0.1.
    OnlyPrivateAddresses,
    /// A router on the way reported the host unreachable, or a firewall rejected the connection as
    /// prohibited.
    HostUnreachable,
    /// The port did not answer within the TCP connect timeout.
    ConnectionTimeout,
    /// Nothing listens on the port, or a firewall rejects the connection.
    ConnectionRefused,
    /// TCP connected, but a handshake failed: TLS, WebSocket, noise or yamux.
    HandshakeFailed,
    /// A node answered, but with a peer id other than the record's.
    WrongPeerId,
    /// The dial ended before it could tell anything about the node.
    Unknown,
    /// A connection came up at some address.
    Reachable,
}

impl Reachability {
    pub const MIN: Self = Self::NoPublishedAddresses;
}

impl From<BackoffReason> for Reachability {
    fn from(reason: BackoffReason) -> Self {
        match reason {
            BackoffReason::ConnectionTimeout => Self::ConnectionTimeout,
            BackoffReason::ConnectionRefused => Self::ConnectionRefused,
            BackoffReason::HostUnreachable => Self::HostUnreachable,
        }
    }
}
