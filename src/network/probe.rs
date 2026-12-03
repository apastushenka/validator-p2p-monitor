//! Test dials that find out whether a peer takes connections.

use anyhow::Context;
use libp2p::{Multiaddr, PeerId};
use tokio::sync::oneshot;

use super::{Command, Network, STOPPED};

impl Network {
    /// Dial the peer only at these addresses, and return whether a connection with it came up,
    /// closing the connection at once.
    pub async fn probe(&self, peer_id: PeerId, addresses: Vec<Multiaddr>) -> anyhow::Result<bool> {
        let (dial_tx, dial_rx) = oneshot::channel();

        let cmd = Command::Probe { peer_id, addresses, dial_tx };
        self.send(cmd).await?;

        let dialed = dial_rx.await.context(STOPPED)?;
        match dialed {
            Ok(()) => Ok(true),
            Err(error) => {
                tracing::debug!(%peer_id, %error, "probe failed");
                Ok(false)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Mutex, time::Duration};

    use libp2p::{Multiaddr, PeerId};
    use prometheus_client::registry::Registry;

    use super::Network;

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

        let reached = network
            .probe(PeerId::random(), vec![address])
            .await
            .unwrap();
        assert!(!reached);
    }

    #[tokio::test]
    async fn probe_without_addresses_fails() {
        let network = network().await;

        let reached = network.probe(PeerId::random(), Vec::new()).await.unwrap();
        assert!(!reached);
    }
}
