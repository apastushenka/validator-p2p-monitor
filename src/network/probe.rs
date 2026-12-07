//! Test dials that find out whether a peer takes connections.

use anyhow::Context;
use libp2p::{Multiaddr, PeerId};
use tokio::sync::oneshot;

use super::{Command, Network, Reachability, STOPPED};

impl Network {
    /// Dial the peer only at these addresses, and return whether a connection with it came up,
    /// closing the connection at once.
    pub async fn probe(
        &self,
        peer_id: PeerId,
        addresses: Vec<Multiaddr>,
    ) -> anyhow::Result<Reachability> {
        let (dial_tx, dial_rx) = oneshot::channel();

        let cmd = Command::Probe { peer_id, addresses, dial_tx };
        self.send(cmd).await?;

        let dialed = dial_rx.await.context(STOPPED)?;
        match dialed {
            Ok(()) => Ok(Reachability::Reachable),
            Err(error) => {
                tracing::debug!(%peer_id, %error, "probe failed");
                Ok(Reachability::Unreachable)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Mutex, time::Duration};

    use libp2p::{Multiaddr, PeerId};
    use prometheus_client::registry::Registry;

    use super::{Network, Reachability};

    async fn network() -> Network {
        let registry = Mutex::new(Registry::default());
        Network::new(None, [0; 32], &[], Duration::from_secs(600), &registry)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn probe_of_unsupported_address_fails() {
        let network = network().await;
        let address: Multiaddr = "/ip4/8.8.8.8/udp/30333/quic-v1".parse().unwrap();

        let reachability = network
            .probe(PeerId::random(), vec![address])
            .await
            .unwrap();
        assert_eq!(reachability, Reachability::Unreachable);
    }

    #[tokio::test]
    async fn probe_without_addresses_fails() {
        let network = network().await;

        let reachability = network.probe(PeerId::random(), Vec::new()).await.unwrap();
        assert_eq!(reachability, Reachability::Unreachable);
    }
}
