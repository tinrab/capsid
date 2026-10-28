use std::io;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use libp2p::{
    PeerId, gossipsub,
    multiaddr::Protocol,
    relay,
    swarm::{
        SwarmEvent,
        dial_opts::{DialOpts, PeerCondition},
    },
};
use tokio::time::Instant;

use super::{
    Command, Connection, Driver, Event, GossipMessage, Incoming, PendingOpen, RetryStatus,
    Validation,
};
use crate::behaviour::BehaviourEvent;
use crate::{Error, FailureKind, Result, Stream};

impl Driver {
    pub(super) async fn run(mut self) -> Result<()> {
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
        let mut tick = tokio::time::interval(Duration::from_millis(250));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                () = self.cancelled.cancelled() => return Ok(()),
                Some(result) = self.opens.join_next(), if !self.opens.is_empty() => {
                    result.map_err(io::Error::other)?;
                }
                Some(result) = self.validations.join_next(), if !self.validations.is_empty() => {
                    let validation = result.map_err(io::Error::other)?;
                    self.validated_message(validation);
                }
                command = self.commands.recv() => {
                    match command {
                        Some(command) => self.command(command),
                        None => return Ok(()),
                    }
                }
                command = self.priority.recv() => {
                    match command {
                        Some(command) => self.command(command),
                        None => return Ok(()),
                    }
                }
                event = self.swarm.next() => {
                    self.swarm_event(event.ok_or(Error::Closed)?)?;
                }
                _ = tick.tick() => self.maintain(),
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
                priority,
                reply,
            } => {
                while let Some(result) = self.opens.try_join_next() {
                    if result.is_err() {
                        self.failure(None, FailureKind::Task, "stream opener task stopped");
                        self.cancelled.cancel();
                        let _ = reply.send(Err(Error::Closed));
                        return;
                    }
                }
                // Every pending open owns a pool permit. Completed task records
                // must not reject a protected open whose permit is available.
                self.open(PendingOpen {
                    peer,
                    protocol,
                    deadline,
                    permit,
                    priority,
                    reply,
                });
            }
            Command::Subscribe {
                topic,
                enabled,
                reply,
            } => {
                let wire = gossipsub::IdentTopic::new(self.validated.config.topic(&topic));
                let Some(gossip) = self.swarm.behaviour_mut().gossip.as_mut() else {
                    let _ = reply.send(Err(Error::Unauthorized));
                    return;
                };
                let result = if enabled {
                    gossip
                        .subscribe(&wire)
                        .map(|_| ())
                        .map_err(|_| Error::Protocol("topic subscription failed"))
                } else {
                    gossip.unsubscribe(&wire);
                    Ok(())
                };
                if result.is_ok() {
                    self.status.send_modify(|status| {
                        if enabled {
                            status.subscriptions.insert(topic);
                        } else {
                            status.subscriptions.remove(&topic);
                        }
                    });
                }
                let _ = reply.send(result);
            }
            Command::Publish {
                topic,
                bytes,
                reply,
            } => {
                let result = if !self
                    .local_rate
                    .accept(self.validated.config.limits.gossip_per_second)
                {
                    Err(Error::Overloaded)
                } else {
                    let topic = gossipsub::IdentTopic::new(self.validated.config.topic(&topic));
                    let Some(gossip) = self.swarm.behaviour_mut().gossip.as_mut() else {
                        let _ = reply.send(Err(Error::Unauthorized));
                        return;
                    };
                    gossip
                        .publish(topic, bytes)
                        .map(|_| ())
                        .map_err(|error| match error {
                            gossipsub::PublishError::Duplicate => {
                                Error::Protocol("duplicate gossip message")
                            }
                            gossipsub::PublishError::NoPeersSubscribedToTopic => {
                                Error::Protocol("no peers subscribed to topic")
                            }
                            gossipsub::PublishError::AllQueuesFull(_) => Error::Overloaded,
                            gossipsub::PublishError::MessageTooLarge => {
                                Error::Protocol("gossip message too large")
                            }
                            gossipsub::PublishError::SigningError(_) => {
                                Error::Protocol("gossip signing failed")
                            }
                            gossipsub::PublishError::TransformFailed(_) => {
                                Error::Protocol("gossip publication rejected")
                            }
                        })
                };
                let _ = reply.send(result);
            }
            Command::Revoke { peer, reply } => {
                self.swarm.behaviour_mut().allow.disallow_peer(peer);
                self.swarm.behaviour_mut().streams.revoke(peer);
                if let Some(gossip) = self.swarm.behaviour_mut().gossip.as_mut() {
                    gossip.remove_explicit_peer(&peer);
                }
                let _ = self.swarm.disconnect_peer_id(peer);
                self.retries.remove(&peer);
                let _ = reply.send(Ok(()));
            }
        }
    }

    fn open(&mut self, open: PendingOpen) {
        let PendingOpen {
            peer,
            protocol,
            deadline,
            permit,
            priority,
            mut reply,
        } = open;
        if reply.is_closed() {
            return;
        }
        if deadline <= Instant::now() {
            let _ = reply.send(Err(Error::Timeout));
            return;
        }
        if !self.swarm.behaviour().allow.allowed_peers().contains(&peer) {
            let _ = reply.send(Err(Error::Unauthorized));
            return;
        }
        let connection = self.connections.iter().find_map(|(id, connection)| {
            (connection.peer == peer && connection.network_verified).then_some(*id)
        });
        let Some(connection) = connection else {
            self.pending_opens.push_back(PendingOpen {
                peer,
                protocol,
                deadline,
                permit,
                priority,
                reply,
            });
            return;
        };
        let (sender, response) = tokio::sync::oneshot::channel();
        self.swarm
            .behaviour_mut()
            .streams
            .open(peer, connection, protocol, sender);
        let limits = self.validated.config.limits.clone();
        let traffic = (!priority).then(|| Arc::clone(&self.traffic));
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
        cancellation: tokio_util::sync::CancellationToken,
    ) {
        let allowed = self
            .validated
            .peers
            .get(&peer)
            .is_some_and(|permission| permission.protocols.contains(&protocol));
        if !allowed || !self.swarm.behaviour().allow.allowed_peers().contains(&peer) {
            self.failure(
                Some(peer),
                FailureKind::Authorization,
                "unauthorized stream",
            );
            return;
        }
        let management = self.validated.management_protocols.contains(&protocol);
        let priority = self.validated.config.priority(&protocol);
        let Ok(permit) = self.pools.try_acquire(management, priority) else {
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
            (!priority).then(|| Arc::clone(&self.traffic)),
        );
        if self
            .incoming_tx
            .try_send(Incoming {
                protocol,
                management,
                peer,
                stream,
            })
            .is_err()
        {
            self.failure(
                Some(peer),
                FailureKind::Capacity,
                "incoming handler queue full or closed",
            );
        }
    }

    fn swarm_event(&mut self, event: SwarmEvent<BehaviourEvent>) -> Result<()> {
        match event {
            SwarmEvent::NewListenAddr { address, .. } => {
                self.status.send_modify(|status| {
                    if !status.listen.contains(&address) && status.listen.len() < 16 {
                        status.listen.push(address);
                    }
                });
            }
            SwarmEvent::ExpiredListenAddr { address, .. } => {
                self.status
                    .send_modify(|status| status.listen.retain(|current| current != &address));
            }
            SwarmEvent::ConnectionEstablished {
                peer_id,
                connection_id,
                endpoint,
                ..
            } => {
                self.connections.insert(
                    connection_id,
                    Connection {
                        peer: peer_id,
                        address: endpoint.get_remote_address().clone(),
                        relayed: endpoint.is_relayed(),
                        network_verified: false,
                    },
                );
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
            SwarmEvent::ListenerClosed { listener_id, .. } => {
                let mut relay = false;
                for (address, listener) in &mut self.relay_listeners {
                    if listener.id == Some(listener_id) {
                        listener.id = None;
                        listener.retry.failed();
                        for protocol in address.iter() {
                            if let Protocol::P2p(peer) = protocol {
                                self.status.send_modify(|status| {
                                    status.reservations.remove(&peer);
                                });
                            }
                        }
                        relay = true;
                    }
                }
                if !relay {
                    return Err(Error::Protocol("TCP listener closed"));
                }
                self.failure(
                    None,
                    FailureKind::Relay,
                    "relay reservation listener closed",
                );
            }
            SwarmEvent::Behaviour(BehaviourEvent::Streams(incoming)) => {
                let identified = self.connections.values().any(|connection| {
                    connection.peer == incoming.peer && connection.network_verified
                });
                if !identified {
                    self.failure(
                        Some(incoming.peer),
                        FailureKind::Protocol,
                        "stream arrived before network identity was verified",
                    );
                    return Ok(());
                }
                let name =
                    self.validated.protocols.iter().find_map(|(name, wire)| {
                        (wire == &incoming.protocol).then(|| name.clone())
                    });
                if let Some(name) = name {
                    self.accept(name, incoming.peer, incoming.stream, incoming.cancellation);
                }
            }
            SwarmEvent::Behaviour(BehaviourEvent::Gossip(gossipsub::Event::Message {
                propagation_source,
                message_id,
                message,
            })) => self.validate_message(propagation_source, message_id, message),
            SwarmEvent::Behaviour(BehaviourEvent::RelayClient(
                relay::client::Event::ReservationReqAccepted { relay_peer_id, .. },
            )) => {
                self.status.send_modify(|status| {
                    status.reservations.insert(relay_peer_id);
                });
            }
            SwarmEvent::Behaviour(BehaviourEvent::RelayServer(event)) => {
                self.status.send_modify(|status| {
                    if let Some(relay) = &mut status.relay_server {
                        relay.event(event);
                    }
                });
            }
            SwarmEvent::Behaviour(BehaviourEvent::Identify(
                libp2p::identify::Event::Received {
                    connection_id,
                    peer_id,
                    info,
                },
            )) => {
                if info.protocol_version
                    == format!("/cell/{}/identify/1", self.validated.config.network)
                    && self
                        .connections
                        .get(&connection_id)
                        .is_some_and(|connection| connection.peer == peer_id)
                {
                    if let Some(connection) = self.connections.get_mut(&connection_id) {
                        connection.network_verified = true;
                    }
                    self.update_connections();
                } else {
                    let pending = std::mem::take(&mut self.pending_opens);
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
            }
            _ => {}
        }
        Ok(())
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
        let topic = self
            .validated
            .config
            .topics
            .iter()
            .find(|topic| {
                gossipsub::IdentTopic::new(self.validated.config.topic(topic)).hash()
                    == message.topic
            })
            .cloned();
        let allowed = self
            .validated
            .peers
            .get(&source)
            .is_some_and(|peer| peer.gossip)
            && self
                .validated
                .peers
                .get(&via)
                .is_some_and(|peer| peer.gossip)
            && self
                .swarm
                .behaviour()
                .allow
                .allowed_peers()
                .contains(&source)
            && self.swarm.behaviour().allow.allowed_peers().contains(&via);
        let capacity = self.validations.len() < self.validated.config.limits.validations;
        let rate = allowed
            && self
                .rates
                .entry(via)
                .or_default()
                .accept(self.validated.config.limits.gossip_per_second);
        if !allowed
            || !capacity
            || !rate
            || topic.is_none()
            || message.data.len() > self.validated.config.limits.gossip_bytes
            || self.validator.is_none()
        {
            if let Some(gossip) = self.swarm.behaviour_mut().gossip.as_mut() {
                gossip.report_message_validation_result(
                    &id,
                    &via,
                    gossipsub::MessageAcceptance::Reject,
                );
            }
            self.failure(
                Some(via),
                FailureKind::Validation,
                "gossip validation or capacity rejected",
            );
            return;
        }
        let Some(topic) = topic else {
            return;
        };
        let Some(validator) = self.validator.clone() else {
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
                result = tokio::time::timeout(Duration::from_secs(2), async { validator(message.clone()).await }) => result.unwrap_or(false),
            };
            Validation { message, id, via, accepted }
        });
    }

    fn validated_message(&mut self, validation: Validation) {
        let allowed = self
            .swarm
            .behaviour()
            .allow
            .allowed_peers()
            .contains(&validation.message.source)
            && self
                .swarm
                .behaviour()
                .allow
                .allowed_peers()
                .contains(&validation.via);
        let accepted = validation.accepted && allowed;
        if !accepted {
            self.failures.record(FailureKind::Validation);
        }
        let result = if accepted {
            gossipsub::MessageAcceptance::Accept
        } else {
            gossipsub::MessageAcceptance::Reject
        };
        if let Some(gossip) = self.swarm.behaviour_mut().gossip.as_mut() {
            gossip.report_message_validation_result(&validation.id, &validation.via, result);
        }
        if accepted {
            let _ = self.events.send(Event::Gossip(validation.message));
        }
    }

    fn maintain(&mut self) {
        let pending = std::mem::take(&mut self.pending_opens);
        for open in pending {
            self.open(open);
        }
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
            retry.next = Instant::now() + Duration::from_secs(30);
            let options = DialOpts::peer_id(*peer)
                .condition(PeerCondition::DisconnectedAndNotDialing)
                .addresses(config.addresses.clone())
                .build();
            if self.swarm.dial(options).is_err() {
                retry.failed();
            }
        }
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
        let retries = self
            .retries
            .iter()
            .take(128)
            .map(|(peer, retry)| RetryStatus {
                peer: *peer,
                after_ms: u64::try_from(
                    retry
                        .next
                        .saturating_duration_since(Instant::now())
                        .as_millis(),
                )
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

    fn update_connections(&mut self) {
        let connections = self.connections.values().cloned().collect();
        self.status
            .send_modify(|status| status.connections = connections);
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
