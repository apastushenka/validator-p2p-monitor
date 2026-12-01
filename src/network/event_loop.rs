//! Starts what [`Network`](super::Network) asks for and forwards each event to whoever is
//! waiting for it.

use std::collections::HashMap;

use libp2p::{
    Swarm,
    futures::StreamExt,
    identify,
    kad::{self, Event::OutboundQueryProgressed, QueryId},
    metrics::{Metrics, Recorder},
    swarm::SwarmEvent,
};
use tokio::sync::mpsc;

use super::{Behaviour, BehaviourEvent, Command, Progress};

pub struct EventLoop {
    swarm: Swarm<Behaviour>,
    commands: mpsc::Receiver<Command>,
    pending_queries: HashMap<QueryId, mpsc::UnboundedSender<Progress>>,
    metrics: Metrics,
}

impl EventLoop {
    pub fn new(
        swarm: Swarm<Behaviour>,
        commands: mpsc::Receiver<Command>,
        metrics: Metrics,
    ) -> Self {
        Self {
            swarm,
            commands,
            pending_queries: HashMap::new(),
            metrics,
        }
    }

    /// Run until the [`Network`](super::Network) is dropped.
    pub async fn run(mut self) {
        loop {
            tokio::select! {
                command = self.commands.recv() => match command {
                    Some(command) => self.handle_command(command),
                    None => return,
                },
                event = self.swarm.select_next_some() => self.handle_swarm_event(event),
            }
        }
    }

    fn handle_command(&mut self, command: Command) {
        let kademlia = &mut self.swarm.behaviour_mut().kademlia;
        let (query, progress) = match command {
            Command::GetClosestPeers { key, progress } => {
                (kademlia.get_closest_peers(key), progress)
            }
            Command::GetRecord { key, progress } => (kademlia.get_record(key), progress),
        };
        self.pending_queries.insert(query, progress);
    }

    fn handle_swarm_event(&mut self, event: SwarmEvent<BehaviourEvent>) {
        self.metrics.record(&event);
        match event.try_into_behaviour_event() {
            Ok(BehaviourEvent::Identify(event)) => self.handle_identify_event(event),
            Ok(BehaviourEvent::Kademlia(event)) => self.handle_kademlia_event(event),
            Err(_) => {}
        }
    }

    fn handle_identify_event(&mut self, event: identify::Event) {
        self.metrics.record(&event);
    }

    /// Forward the event of a query to whoever started it, and forget the query after its last.
    fn handle_kademlia_event(&mut self, event: kad::Event) {
        self.metrics.record(&event);
        let OutboundQueryProgressed { id, result, stats, step } = event else {
            return;
        };
        let Some(progress) = self.pending_queries.get(&id) else {
            return;
        };

        let sent = progress.send(Progress { result, stats, last: step.last });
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
}
