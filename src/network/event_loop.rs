//! Starts what [`Network`](super::Network) asks for and forwards each event to whoever is
//! waiting for it.

use std::collections::HashMap;

use libp2p::{
    Multiaddr, PeerId, Swarm,
    futures::StreamExt,
    identify,
    kad::{self, Event::OutboundQueryProgressed, QueryId},
    metrics::{Metrics, Recorder},
    swarm::{
        ConnectionId, SwarmEvent,
        dial_opts::{DialOpts, PeerCondition},
    },
};
use tokio::sync::{mpsc, oneshot};

use super::{
    Behaviour, BehaviourEvent, Command, DialResult, Progress,
    backoff::{Backoff, Bypass},
};

pub struct EventLoop {
    swarm: Swarm<Behaviour>,
    backoff: Backoff,
    commands_rx: mpsc::Receiver<Command>,
    pending_queries: HashMap<QueryId, mpsc::UnboundedSender<Progress>>,
    pending_probes: HashMap<ConnectionId, (oneshot::Sender<DialResult>, Bypass)>,
    metrics: Metrics,
}

impl EventLoop {
    pub fn new(
        swarm: Swarm<Behaviour>,
        backoff: Backoff,
        commands_rx: mpsc::Receiver<Command>,
        metrics: Metrics,
    ) -> Self {
        Self {
            swarm,
            backoff,
            commands_rx,
            pending_queries: HashMap::new(),
            pending_probes: HashMap::new(),
            metrics,
        }
    }

    /// Run until the [`Network`](super::Network) is dropped.
    pub async fn run(mut self) {
        loop {
            tokio::select! {
                command = self.commands_rx.recv() => match command {
                    Some(command) => self.handle_command(command),
                    None => return,
                },
                event = self.swarm.select_next_some() => self.handle_swarm_event(event),
            }
        }
    }

    fn handle_command(&mut self, command: Command) {
        match command {
            Command::GetClosestPeers { key, progress_tx } => {
                let query = self.swarm.behaviour_mut().kademlia.get_closest_peers(key);
                self.pending_queries.insert(query, progress_tx);
            }
            Command::GetRecord { key, progress_tx } => {
                let query = self.swarm.behaviour_mut().kademlia.get_record(key);
                self.pending_queries.insert(query, progress_tx);
            }
            Command::Probe { peer_id, addresses, dial_tx } => {
                self.start_probe(peer_id, addresses, dial_tx);
            }
        }
    }

    fn start_probe(
        &mut self,
        peer_id: PeerId,
        addresses: Vec<Multiaddr>,
        dial_tx: oneshot::Sender<DialResult>,
    ) {
        // The probe dials the addresses itself, since a failure that the backoff holds can be many
        // minutes old.
        let bypass = self.backoff.bypass(peer_id);

        // Kademlia may already be connected to the peer, and the probe of the other family may be
        // dialing it.
        let opts = DialOpts::peer_id(peer_id)
            .condition(PeerCondition::Always)
            .addresses(addresses)
            .build();
        let connection_id = opts.connection_id();

        match self.swarm.dial(opts) {
            Ok(()) => {
                self.pending_probes.insert(connection_id, (dial_tx, bypass));
            }
            // No swarm event follows a dial that fails at once.
            Err(error) => {
                let _ = dial_tx.send(Err(error));
            }
        }
    }

    fn handle_swarm_event(&mut self, event: SwarmEvent<BehaviourEvent>) {
        self.metrics.record(&event);
        match event.try_into_behaviour_event() {
            Ok(BehaviourEvent::Identify(event)) => self.handle_identify_event(event),
            Ok(BehaviourEvent::Kademlia(event)) => self.handle_kademlia_event(event),
            Err(SwarmEvent::ConnectionClosed { connection_id, .. }) => {
                self.finish_probe(connection_id, Ok(None));
            }
            Err(SwarmEvent::OutgoingConnectionError { connection_id, error, .. }) => {
                self.finish_probe(connection_id, Err(error));
            }
            Err(_) => {}
        }
    }

    fn handle_identify_event(&mut self, event: identify::Event) {
        self.metrics.record(&event);
        match event {
            identify::Event::Received { connection_id, info, .. } => {
                self.finish_probe(connection_id, Ok(Some(info)));
            }
            identify::Event::Error { connection_id, .. } => {
                self.finish_probe(connection_id, Ok(None));
            }
            identify::Event::Sent { .. } | identify::Event::Pushed { .. } => {}
        }
    }

    /// Forward the event of a query to whoever started it, and forget the query after its last.
    fn handle_kademlia_event(&mut self, event: kad::Event) {
        self.metrics.record(&event);
        let OutboundQueryProgressed { id, result, stats, step } = event else {
            return;
        };
        let Some(progress_tx) = self.pending_queries.get(&id) else {
            return;
        };

        let sent = progress_tx.send(Progress { result, stats, last: step.last });
        if step.last {
            self.pending_queries.remove(&id);
        } else if sent.is_err() {
            // Whoever started the query has stopped waiting for it, so the query can end now. Its
            // last event still comes and removes it from the pending ones.
            if let Some(mut query) = self.swarm.behaviour_mut().kademlia.query_mut(&id) {
                query.finish();
            }
        }
    }

    fn finish_probe(&mut self, connection_id: ConnectionId, dialed: DialResult) {
        let Some((dial_tx, _bypass)) = self.pending_probes.remove(&connection_id) else {
            return;
        };

        if dialed.is_ok() {
            self.swarm.close_connection(connection_id);
        }
        let _ = dial_tx.send(dialed);
    }
}
