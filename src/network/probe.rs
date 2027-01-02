//! Test dials that find out whether a peer takes connections and how it identifies itself.

use anyhow::Context;
use libp2p::{Multiaddr, PeerId};
use tokio::sync::oneshot;

use super::{Command, Network, Reachability, STOPPED, dial_error::DialFailure};

impl Network {
    /// Dial the peer only at these addresses, closing the connection once the peer identifies
    /// itself or fails to.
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
            Ok(info) => {
                let agent_version = info.map(|info| info.agent_version);
                tracing::debug!(%peer_id, ?agent_version, "probe connected");
                Ok(Reachability::Reachable { peer_id, agent_version })
            }
            Err(error) => {
                tracing::debug!(%peer_id, %error, "probe failed");
                Ok(error.reachability())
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
    async fn unsupported_address_is_unknown() {
        let network = network().await;
        let address: Multiaddr = "/ip4/8.8.8.8/udp/30333/quic-v1".parse().unwrap();

        let reachability = network
            .probe(PeerId::random(), vec![address])
            .await
            .unwrap();
        assert_eq!(reachability, Reachability::Unknown);
    }

    #[tokio::test]
    async fn probe_without_addresses_is_unknown() {
        let network = network().await;

        let reachability = network.probe(PeerId::random(), Vec::new()).await.unwrap();
        assert_eq!(reachability, Reachability::Unknown);
    }
}
