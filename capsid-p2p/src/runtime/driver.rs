use std::{mem, sync::Arc, time::Duration};

use futures_util::StreamExt;
use libp2p::{
    Multiaddr, PeerId,
    core::transport::ListenerId,
    gossipsub, identify,
    multiaddr::Protocol,
    relay,
    swarm::{
        ConnectionId, SwarmEvent,
        dial_opts::{DialOpts, PeerCondition},
    },
};
use tokio::{sync::oneshot, time::Instant};
use tokio_util::sync::CancellationToken;

use super::{
    Command, Connection, Driver, Event, GossipMessage, Incoming, PendingOpen, RetryStatus,
    UnverifiedStream, Validation,
};
use crate::{
    Error, FailureKind, Result, Stream,
    behaviour::{BehaviourEvent, streams},
    config::StreamClass,
    traffic::Traffic,
};

const MAINTENANCE: Duration = Duration::from_millis(250);

const VALIDATION_TIMEOUT: Duration = Duration::from_secs(2);

const DIAL_RETRY: Duration = Duration::from_secs(30);

const MAX_LISTEN_ADDRESSES: usize = 16;

const MAX_REPORTED_RETRIES: usize = 128;

impl Driver {
    pub(crate) async fn run(mut self) -> Result<()> {
        let result = self.drive().await;
        self.cancelled.cancel();
        self.commands.close();
        self.priority.close();
        self.opens.abort_all();
        self.validations.abort_all();
        while self.opens.join_next().await.is_some() {}
        while self.validations.join_next().await.is_some() {}
        self.status.send_modify(|status| {
            status.connections.clear();
            status.listen.clear();
            status.reservations.clear();
            status.retries.clear();
            if let Some(relay) = &mut status.relay_server {
                relay.reservations.clear();
                relay.active_circuits = 0;
                if let Some(budget) = &self.relay_budget {
                    relay.traffic = budget.snapshot();
                }
            }

            status.stopped = true;
            status.failures = self.failures.snapshot();
        });
        // Dropping the swarm also closes transports and relayed streams.
        result
    }

    async fn drive(&mut self) -> Result<()> {
        let mut tick = tokio::time::interval(MAINTENANCE);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            let command = tokio::select! {
                () = self.cancelled.cancelled() => return Ok(()),
                Some(result) = self.opens.join_next(), if !self.opens.is_empty() => {
                    result?;
                    continue;
                }
                Some(result) = self.validations.join_next(), if !self.validations.is_empty() => {
                    self.validated_message(result?);
                    continue;
                }
                command = self.commands.recv() => command,
                command = self.priority.recv() => command,
                event = self.swarm.next() => {
                    self.swarm_event(event.ok_or(Error::Closed)?)?;
                    continue;
                }
                _ = tick.tick() => {
                    self.maintain();
                    continue;
                }
            };
            match command {
                Some(command) => self.command(command),
                None => return Ok(()),
            }
        }
    }

    fn command(&mut self, command: Command) {
        match command {
            Command::Open {
                peer,
                protocol,
                deadline,
                permit,
                class,
                reply,
            } => self.open_command(PendingOpen {
                peer,
                protocol,
                deadline,
                permit,
                class,
                reply,
            }),
            Command::Subscribe { topic, reply } => {
                let _ = reply.send(self.subscribe(topic));
            }
            Command::Publish {
                topic,
                bytes,
                reply,
            } => {
                let _ = reply.send(self.publish(&topic, bytes));
            }
            Command::Revoke { peer, reply } => {
                self.revoke(peer);
                let _ = reply.send(Ok(()));
            }
        }
    }

    fn open_command(&mut self, open: PendingOpen) {
        while let Some(result) = self.opens.try_join_next() {
            if result.is_err() {
                self.failure(None, FailureKind::Task, "stream opener task stopped");
                self.cancelled.cancel();
                let _ = open.reply.send(Err(Error::Closed));
                return;
            }
        }

        // Every pending open owns a pool permit. Completed task records must
        // not reject a protected open whose permit is available.
        self.open(open);
    }

    fn subscribe(&mut self, topic: String) -> Result<()> {
        let wire = gossipsub::IdentTopic::new(self.validated.config.topic(&topic));
        let gossip = self
            .swarm
            .behaviour_mut()
            .gossip
            .as_mut()
            .ok_or(Error::Unauthorized)?;
        gossip
            .subscribe(&wire)
            .map_err(|_| Error::Protocol("topic subscription failed"))?;
        self.status.send_modify(|status| {
            status.subscriptions.insert(topic);
        });
        Ok(())
    }

    fn publish(&mut self, topic: &str, bytes: Vec<u8>) -> Result<()> {
        if !self
            .local_rate
            .accept(self.validated.config.limits.gossip_per_second)
        {
            return Err(Error::Overloaded);
        }

        let topic = gossipsub::IdentTopic::new(self.validated.config.topic(topic));
        let gossip = self
            .swarm
            .behaviour_mut()
            .gossip
            .as_mut()
            .ok_or(Error::Unauthorized)?;
        gossip.publish(topic, bytes).map_err(publish_error)?;
        Ok(())
    }

    fn revoke(&mut self, peer: PeerId) {
        let behaviour = self.swarm.behaviour_mut();
        behaviour.allow.disallow_peer(peer);
        behaviour.streams.revoke(peer);
        if let Some(gossip) = behaviour.gossip.as_mut() {
            gossip.remove_explicit_peer(&peer);
        }

        let _ = self.swarm.disconnect_peer_id(peer);
        self.retries.remove(&peer);
    }

    fn open(&mut self, open: PendingOpen) {
        if open.reply.is_closed() {
            return;
        }

        if open.deadline <= Instant::now() {
            let _ = open.reply.send(Err(Error::Timeout));
            return;
        }

        if !self.allowed(&open.peer) {
            let _ = open.reply.send(Err(Error::Unauthorized));
            return;
        }

        let Some(connection) = self.verified_connection(open.peer) else {
            self.pending_opens.push_back(open);
            return;
        };
        let PendingOpen {
            peer,
            protocol,
            deadline,
            permit,
            class,
            mut reply,
        } = open;
        let (sender, response) = oneshot::channel();
        self.swarm
            .behaviour_mut()
            .streams
            .open(peer, connection, protocol, sender);
        let limits = self.validated.config.limits.clone();
        let traffic = self.traffic_for(class);
        self.opens.spawn(async move {
            let result = tokio::select! {
                () = reply.closed() => return,
                result = tokio::time::timeout_at(deadline, response) => match result {
                    Err(_) => Err(Error::Timeout),
                    Ok(Err(_)) => Err(Error::Closed),
                    Ok(Ok(Err(error))) => Err(error),
                    Ok(Ok(Ok(negotiated))) => Ok(Stream::new(negotiated.stream, deadline, negotiated.cancellation, permit, &limits, traffic)),
                }
            };
            let _ = reply.send(result);
        });
    }

    fn accept(
        &mut self,
        protocol: String,
        peer: PeerId,
        stream: libp2p::Stream,
        cancellation: CancellationToken,
    ) {
        let permitted = self
            .validated
            .peers
            .get(&peer)
            .is_some_and(|permission| permission.protocols.contains(&protocol));
        if !permitted || !self.allowed(&peer) {
            self.failure(
                Some(peer),
                FailureKind::Authorization,
                "unauthorized stream",
            );
            return;
        }

        let class = self.validated.config.class(&protocol);
        let Ok(permit) = self.pools.try_acquire(class) else {
            self.failure(
                Some(peer),
                FailureKind::Capacity,
                "stream capacity exhausted",
            );
            return;
        };
        let stream = Stream::new(
            stream,
            Instant::now() + self.validated.config.deadline(),
            cancellation,
            permit,
            &self.validated.config.limits,
            self.traffic_for(class),
        );
        let incoming = Incoming {
            protocol,
            management: class != StreamClass::Application,
            peer,
            stream,
        };
        if self.incoming_tx.try_send(incoming).is_err() {
            self.failure(
                Some(peer),
                FailureKind::Capacity,
                "incoming handler queue full or closed",
            );
        }
    }

    fn traffic_for(&self, class: StreamClass) -> Option<Arc<Traffic>> {
        (class != StreamClass::Priority).then(|| Arc::clone(&self.traffic))
    }

    fn allowed(&self, peer: &PeerId) -> bool {
        self.swarm.behaviour().allow.allowed_peers().contains(peer)
    }

    fn verified_connection(&self, peer: PeerId) -> Option<ConnectionId> {
        self.connections.iter().find_map(|(id, connection)| {
            (connection.peer == peer && connection.network_verified).then_some(*id)
        })
    }

    fn swarm_event(&mut self, event: SwarmEvent<BehaviourEvent>) -> Result<()> {
        match event {
            SwarmEvent::NewListenAddr { address, .. } => self.status.send_modify(|status| {
                if !status.listen.contains(&address) && status.listen.len() < MAX_LISTEN_ADDRESSES {
                    status.listen.push(address);
                }
            }),
            SwarmEvent::ExpiredListenAddr { address, .. } => self
                .status
                .send_modify(|status| status.listen.retain(|current| current != &address)),
            SwarmEvent::ConnectionEstablished {
                peer_id,
                connection_id,
                endpoint,
                ..
            } => {
                let connection = Connection {
                    peer: peer_id,
                    address: endpoint.get_remote_address().clone(),
                    relayed: endpoint.is_relayed(),
                    network_verified: false,
                };
                self.connections.insert(connection_id, connection);
                self.retries.remove(&peer_id);
                self.update_connections();
            }
            SwarmEvent::ConnectionClosed {
                peer_id,
                connection_id,
                ..
            } => {
                self.connections.remove(&connection_id);
                self.status.send_modify(|status| {
                    status.reservations.remove(&peer_id);
                });
                self.update_connections();
            }
            SwarmEvent::OutgoingConnectionError { peer_id, .. } => {
                if let Some(peer) = peer_id {
                    self.retries.entry(peer).or_default().failed();
                }

                self.failure(
                    peer_id,
                    FailureKind::Connection,
                    "connection attempt failed",
                );
            }
            SwarmEvent::IncomingConnectionError { .. } => self.failure(
                None,
                FailureKind::Connection,
                "incoming connection rejected",
            ),
            SwarmEvent::ListenerClosed { listener_id, .. } => self.listener_closed(listener_id)?,
            SwarmEvent::Behaviour(event) => self.behaviour_event(event),
            _ => {}
        }
        Ok(())
    }

    fn behaviour_event(&mut self, event: BehaviourEvent) {
        match event {
            BehaviourEvent::Streams(incoming) => self.incoming_stream(incoming),
            BehaviourEvent::Gossip(gossipsub::Event::Message {
                propagation_source,
                message_id,
                message,
            }) => self.validate_message(propagation_source, message_id, message),
            BehaviourEvent::RelayClient(relay::client::Event::ReservationReqAccepted {
                relay_peer_id,
                ..
            }) => self.status.send_modify(|status| {
                status.reservations.insert(relay_peer_id);
            }),
            BehaviourEvent::RelayServer(event) => self.status.send_modify(|status| {
                if let Some(relay) = &mut status.relay_server {
                    relay.event(event);
                }
            }),
            BehaviourEvent::Identify(identify::Event::Received {
                connection_id,
                peer_id,
                info,
            }) => self.identified(connection_id, peer_id, &info),
            _ => {}
        }
    }

    fn listener_closed(&mut self, listener_id: ListenerId) -> Result<()> {
        let mut relay = false;
        for (address, listener) in &mut self.relay_listeners {
            if listener.id != Some(listener_id) {
                continue;
            }

            listener.id = None;
            listener.retry.failed();
            relay = true;
            self.status.send_modify(|status| {
                for peer in relay_peers(address) {
                    status.reservations.remove(&peer);
                }
            });
        }

        if !relay {
            return Err(Error::Protocol("TCP listener closed"));
        }

        self.failure(
            None,
            FailureKind::Relay,
            "relay reservation listener closed",
        );
        Ok(())
    }

    fn incoming_stream(&mut self, incoming: streams::Incoming) {
        if self.verified_connection(incoming.peer).is_none() {
            // The opener verifies the network domain before it opens a stream, so
            // a stream can arrive before this side's identify exchange completes.
            // Hold it until verification instead of dropping a stream the opener
            // already counts as open.
            let limits = &self.validated.config.limits;
            if self.unverified_streams.len() < limits.streams + limits.management_streams {
                self.unverified_streams.push_back(UnverifiedStream {
                    incoming,
                    deadline: Instant::now() + self.validated.config.deadline(),
                });
            } else {
                self.unverified_stream_dropped(incoming.peer);
            }
            return;
        }

        let name = self
            .validated
            .protocols
            .iter()
            .find_map(|(name, wire)| (wire == &incoming.protocol).then(|| name.clone()));
        if let Some(name) = name {
            self.accept(name, incoming.peer, incoming.stream, incoming.cancellation);
        }
    }

    fn identified(&mut self, connection_id: ConnectionId, peer_id: PeerId, info: &identify::Info) {
        let expected = format!("/capsid/{}/identify/1", self.validated.config.network);
        let connection = self
            .connections
            .get_mut(&connection_id)
            .filter(|connection| connection.peer == peer_id);
        if let Some(connection) = connection
            && info.protocol_version == expected
        {
            connection.network_verified = true;
            self.update_connections();
            let held = mem::take(&mut self.unverified_streams);
            for stream in held {
                if stream.incoming.peer == peer_id {
                    self.incoming_stream(stream.incoming);
                } else {
                    self.unverified_streams.push_back(stream);
                }
            }
            return;
        }

        let pending = mem::take(&mut self.pending_opens);
        for open in pending {
            if open.peer == peer_id {
                let _ = open.reply.send(Err(Error::Unsupported));
            } else {
                self.pending_opens.push_back(open);
            }
        }

        let _ = self.swarm.disconnect_peer_id(peer_id);
        self.failure(
            Some(peer_id),
            FailureKind::Protocol,
            "peer network domain mismatch",
        );
    }

    fn validate_message(
        &mut self,
        via: PeerId,
        id: gossipsub::MessageId,
        message: gossipsub::Message,
    ) {
        let Some(source) = message.source else {
            return;
        };
        let config = &self.validated.config;
        let topic = config
            .topics
            .iter()
            .find(|topic| gossipsub::IdentTopic::new(config.topic(topic)).hash() == message.topic)
            .cloned();
        let gossips = |peer: &PeerId| {
            self.validated
                .peers
                .get(peer)
                .is_some_and(|permission| permission.gossip)
        };
        let allowed =
            gossips(&source) && gossips(&via) && self.allowed(&source) && self.allowed(&via);
        let capacity = self.validations.len() < config.limits.validations;
        let oversized = message.data.len() > config.limits.gossip_bytes;
        let rate = allowed
            && self
                .rates
                .entry(via)
                .or_default()
                .accept(self.validated.config.limits.gossip_per_second);
        let (Some(topic), Some(validator), true, true, false) =
            (topic, self.validator.clone(), rate, capacity, oversized)
        else {
            self.report(&id, &via, gossipsub::MessageAcceptance::Reject);
            self.failure(
                Some(via),
                FailureKind::Validation,
                "gossip validation or capacity rejected",
            );
            return;
        };
        let message = GossipMessage {
            source,
            via,
            topic,
            id: id.to_string(),
            data: message.data,
        };
        let cancellation = self.cancelled.clone();
        self.validations.spawn(async move {
            let accepted = tokio::select! {
                () = cancellation.cancelled() => false,
                result = tokio::time::timeout(VALIDATION_TIMEOUT, validator(message.clone())) => result.unwrap_or(false),
            };
            Validation { message, id, via, accepted }
        });
    }

    fn validated_message(&mut self, validation: Validation) {
        let accepted = validation.accepted
            && self.allowed(&validation.message.source)
            && self.allowed(&validation.via);
        let result = if accepted {
            gossipsub::MessageAcceptance::Accept
        } else {
            self.failures.record(FailureKind::Validation);
            gossipsub::MessageAcceptance::Reject
        };
        self.report(&validation.id, &validation.via, result);
        if accepted {
            let _ = self.events.send(Event::Gossip(validation.message));
        }
    }

    fn report(
        &mut self,
        id: &gossipsub::MessageId,
        via: &PeerId,
        result: gossipsub::MessageAcceptance,
    ) {
        if let Some(gossip) = self.swarm.behaviour_mut().gossip.as_mut() {
            gossip.report_message_validation_result(id, via, result);
        }
    }

    fn maintain(&mut self) {
        let pending = mem::take(&mut self.pending_opens);
        for open in pending {
            self.open(open);
        }

        let now = Instant::now();
        let held = mem::take(&mut self.unverified_streams);
        for stream in held {
            let peer = stream.incoming.peer;
            if stream.deadline <= now || !self.swarm.is_connected(&peer) {
                self.unverified_stream_dropped(peer);
            } else {
                self.unverified_streams.push_back(stream);
            }
        }

        self.dial_peers();
        self.listen_on_relays();
        let retries = self
            .retries
            .iter()
            .take(MAX_REPORTED_RETRIES)
            .map(|(peer, retry)| RetryStatus {
                peer: *peer,
                after_ms: u64::try_from(retry.next.saturating_duration_since(now).as_millis())
                    .unwrap_or(u64::MAX),
            })
            .collect();
        self.status.send_modify(|status| {
            status.retries = retries;
            status.failures = self.failures.snapshot();
            if let (Some(relay), Some(budget)) = (&mut status.relay_server, &self.relay_budget) {
                relay.traffic = budget.snapshot();
            }
        });
    }

    fn dial_peers(&mut self) {
        for (peer, config) in &self.validated.peers {
            if config.addresses.is_empty()
                || self.swarm.is_connected(peer)
                || !self.swarm.behaviour().allow.allowed_peers().contains(peer)
            {
                continue;
            }

            let retry = self.retries.entry(*peer).or_default();
            if retry.next > Instant::now() {
                continue;
            }

            retry.next = Instant::now() + DIAL_RETRY;
            let options = DialOpts::peer_id(*peer)
                .condition(PeerCondition::DisconnectedAndNotDialing)
                .addresses(config.addresses.clone())
                .build();
            if self.swarm.dial(options).is_err() {
                retry.failed();
            }
        }
    }

    fn listen_on_relays(&mut self) {
        for (address, listener) in &mut self.relay_listeners {
            if listener.id.is_none() && listener.retry.next <= Instant::now() {
                match self
                    .swarm
                    .listen_on(address.clone().with(Protocol::P2pCircuit))
                {
                    Ok(id) => listener.id = Some(id),
                    Err(_) => listener.retry.failed(),
                }
            }
        }
    }

    fn update_connections(&mut self) {
        let connections = self.connections.values().cloned().collect();
        self.status
            .send_modify(|status| status.connections = connections);
    }

    fn unverified_stream_dropped(&self, peer: PeerId) {
        self.failure(
            Some(peer),
            FailureKind::Protocol,
            "stream arrived before network identity was verified",
        );
    }

    fn failure(&self, peer: Option<PeerId>, kind: FailureKind, reason: &'static str) {
        self.failures.record(kind);
        self.status.send_modify(|status| {
            status.last_error = Some(reason.into());
        });
        let _ = self.events.send(Event::Failure {
            peer,
            category: kind,
            reason: reason.into(),
        });
    }
}

fn relay_peers(address: &Multiaddr) -> impl Iterator<Item = PeerId> + '_ {
    address.iter().filter_map(|protocol| match protocol {
        Protocol::P2p(peer) => Some(peer),
        _ => None,
    })
}

fn publish_error(error: gossipsub::PublishError) -> Error {
    match error {
        gossipsub::PublishError::Duplicate => Error::Protocol("duplicate gossip message"),
        gossipsub::PublishError::NoPeersSubscribedToTopic => {
            Error::Protocol("no peers subscribed to topic")
        }
        gossipsub::PublishError::AllQueuesFull(_) => Error::Overloaded,
        gossipsub::PublishError::MessageTooLarge => Error::Protocol("gossip message too large"),
        gossipsub::PublishError::SigningError(_) => Error::Protocol("gossip signing failed"),
        gossipsub::PublishError::TransformFailed(_) => {
            Error::Protocol("gossip publication rejected")
        }
    }
}
