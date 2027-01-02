use libp2p::PeerId;
use prometheus_client::encoding::EncodeLabelValue;
use serde::Serialize;

use super::backoff::BackoffReason;

/// Whether a node takes connections, how far a dial to it got, or why it was not dialed. Several
/// addresses take the one of the greatest kind among them, so the order of the variants matters.
#[derive(Clone, Debug, PartialEq, strum::EnumDiscriminants)]
#[strum_discriminants(
    name(ReachabilityKind),
    derive(PartialOrd, Ord, EncodeLabelValue, Serialize, strum::EnumIter)
)]
pub enum Reachability {
    /// No valid record, or no TCP address in it to dial. An IP counts only if it is global, unlike
    /// 10.0.0.1 or 127.0.0.1, and a DNS name only if it resolves to an IP of the family.
    NoPublicAddresses,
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
    /// A connection came up at some address. The agent version is `None` when the peer did not
    /// identify itself.
    Reachable {
        peer_id: PeerId,
        agent_version: Option<String>,
    },
}

impl Reachability {
    pub const MIN: Self = Self::NoPublicAddresses;

    /// `None` unless this is the peer that took the connection, and it identified itself.
    pub fn agent_version(&self, peer_id: PeerId) -> Option<&str> {
        match self {
            Self::Reachable {
                peer_id: reached,
                agent_version,
            } if *reached == peer_id => agent_version.as_deref(),
            _ => None,
        }
    }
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
