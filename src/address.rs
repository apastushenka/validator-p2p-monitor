//! What kind of p2p address a peer publishes, told apart without the network.

use std::net::{IpAddr, SocketAddr};

use ip_network::IpNetwork;
use libp2p::{
    PeerId,
    multiaddr::{Multiaddr, Protocol},
};
use prometheus_client::encoding::EncodeLabelValue;

#[derive(Clone, Copy, Debug, PartialEq, Eq, EncodeLabelValue)]
pub enum Family {
    Ipv4,
    Ipv6,
}

/// A bare `/dns` belongs to both families and is looked up within the given one.
pub fn for_family(address: &Multiaddr, family: Family) -> Option<Multiaddr> {
    use Protocol::*;

    let first = address.iter().next()?;
    match (family, first) {
        (Family::Ipv4, Ip4(_) | Dns4(_)) => Some(address.clone()),
        (Family::Ipv4, Dns(name)) => address.replace(0, |_| Some(Dns4(name))),
        (Family::Ipv6, Ip6(_) | Dns6(_)) => Some(address.clone()),
        (Family::Ipv6, Dns(name)) => address.replace(0, |_| Some(Dns6(name))),
        _ => None,
    }
}

/// The monitor's transports dial TCP, bare or under WebSocket, and nothing else.
pub fn is_over_tcp(address: &Multiaddr) -> bool {
    if !matches!(address.iter().nth(1), Some(Protocol::Tcp(_))) {
        return false;
    }
    address.iter().skip(2).all(|protocol| {
        matches!(
            protocol,
            Protocol::Ws(_) | Protocol::Wss(_) | Protocol::Tls | Protocol::P2p(_)
        )
    })
}

/// A name counts as public, as the dial filter checks its IPs once resolved.
pub fn is_public(address: &Multiaddr) -> bool {
    is_dns(address) || is_global(address)
}

fn is_dns(address: &Multiaddr) -> bool {
    matches!(
        address.iter().next(),
        Some(Protocol::Dns4(_) | Protocol::Dns6(_))
    )
}

/// Whether a dial to the address reaches a global IP and nothing else.
///
/// The address must hold exactly one IP. With two, it fails even if both are global: which of them
/// gets dialed depends on the transport, as libp2p-tcp takes the last one.
pub fn is_global(address: &Multiaddr) -> bool {
    let mut ips = address.iter().filter_map(ip_addr);

    // The canonical form turns an IPv4-mapped IPv6 address into its IPv4 one, which ip_network
    // would otherwise take for a global address.
    matches!(
        (ips.next(), ips.next()),
        (Some(ip), None) if IpNetwork::from(ip.to_canonical()).is_global()
    )
}

/// The peer id from the last `/p2p` of the address. An address through a relay has another
/// `/p2p` before `/p2p-circuit`, with the relay's peer id.
pub fn peer_id(address: &Multiaddr) -> Option<PeerId> {
    match address.iter().last() {
        Some(Protocol::P2p(peer_id)) => Some(peer_id),
        _ => None,
    }
}

/// The IP and port the address starts with.
pub fn socket_addr(address: &Multiaddr) -> Option<SocketAddr> {
    let mut protocols = address.iter();
    let ip = protocols.next().and_then(ip_addr)?;
    match protocols.next() {
        Some(Protocol::Tcp(port)) => Some(SocketAddr::new(ip, port)),
        _ => None,
    }
}

fn ip_addr(protocol: Protocol) -> Option<IpAddr> {
    match protocol {
        Protocol::Ip4(ip) => Some(IpAddr::V4(ip)),
        Protocol::Ip6(ip) => Some(IpAddr::V6(ip)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use libp2p::{Multiaddr, PeerId};

    use super::{Family, for_family, is_global, is_over_tcp, peer_id};

    fn check(address: &str) -> bool {
        is_global(&address.parse().unwrap())
    }

    fn multiaddr(address: &str) -> Multiaddr {
        address.parse().unwrap()
    }

    fn in_family(address: &str, family: Family) -> Option<Multiaddr> {
        for_family(&multiaddr(address), family)
    }

    #[test]
    fn addresses_belong_to_their_family() {
        let ip4 = "/ip4/8.8.8.8/tcp/30333";
        let ip6 = "/ip6/2001:4860:4860::8888/tcp/30333";

        assert_eq!(in_family(ip4, Family::Ipv4), Some(multiaddr(ip4)));
        assert_eq!(in_family(ip4, Family::Ipv6), None);
        assert_eq!(in_family(ip6, Family::Ipv6), Some(multiaddr(ip6)));
        assert_eq!(in_family(ip6, Family::Ipv4), None);
        assert_eq!(in_family("/dns4/example.com/tcp/30333", Family::Ipv6), None);
        assert_eq!(in_family("/dns6/example.com/tcp/30333", Family::Ipv4), None);
    }

    #[test]
    fn bare_dns_name_is_looked_up_in_each_family() {
        let name = "/dns/example.com/tcp/30333";

        assert_eq!(
            in_family(name, Family::Ipv4),
            Some(multiaddr("/dns4/example.com/tcp/30333"))
        );
        assert_eq!(
            in_family(name, Family::Ipv6),
            Some(multiaddr("/dns6/example.com/tcp/30333"))
        );
    }

    #[test]
    fn only_tcp_and_websocket_are_dialed() {
        let relayed = format!(
            "/ip4/8.8.8.8/tcp/30333/p2p/{}/p2p-circuit/p2p/{}",
            PeerId::random(),
            PeerId::random()
        );

        assert!(is_over_tcp(&multiaddr("/ip4/8.8.8.8/tcp/30333")));
        assert!(is_over_tcp(&multiaddr("/ip4/8.8.8.8/tcp/30333/ws")));
        assert!(is_over_tcp(&multiaddr("/ip4/8.8.8.8/tcp/443/wss")));
        assert!(!is_over_tcp(&multiaddr("/ip4/8.8.8.8/udp/30333/quic-v1")));
        assert!(!is_over_tcp(&multiaddr(&relayed)));
    }

    #[test]
    fn global_address_is_dialed() {
        assert!(check("/ip4/8.8.8.8/tcp/30333"));
        assert!(check("/ip6/2001:4860:4860::8888/tcp/30333"));
        assert!(check("/ip6/::ffff:8.8.8.8/tcp/30333"));
    }

    #[test]
    fn local_and_private_addresses_are_not_dialed() {
        assert!(!check("/ip4/127.0.0.1/tcp/30333"));
        assert!(!check("/ip4/10.0.0.1/tcp/30333"));
        assert!(!check("/ip4/192.168.1.1/tcp/30333"));
        assert!(!check("/ip6/::1/tcp/30333"));
        assert!(!check("/ip6/::ffff:127.0.0.1/tcp/30333"));
        assert!(!check("/ip6/::ffff:10.0.0.1/tcp/30333"));
    }

    #[test]
    fn address_with_two_ips_is_not_dialed() {
        assert!(!check("/ip4/8.8.8.8/ip4/127.0.0.1/tcp/30333"));
        assert!(!check("/ip4/8.8.8.8/ip4/8.8.4.4/tcp/30333"));
    }

    #[test]
    fn address_without_ip_is_not_dialed() {
        assert!(!check("/dns/example.com/tcp/30333"));
    }

    #[test]
    fn relayed_address_names_its_destination() {
        let (relay, destination) = (PeerId::random(), PeerId::random());
        let address = format!("/ip4/8.8.8.8/tcp/30333/p2p/{relay}/p2p-circuit/p2p/{destination}");

        assert_eq!(peer_id(&address.parse().unwrap()), Some(destination));
    }

    #[test]
    fn address_without_p2p_names_no_peer() {
        assert_eq!(peer_id(&"/ip4/8.8.8.8/tcp/30333".parse().unwrap()), None);
    }
}
