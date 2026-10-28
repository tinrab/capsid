use std::collections::{BTreeMap, VecDeque};
use std::convert::Infallible;
use std::future::{Ready, ready};
use std::task::{Context, Poll};
use std::time::Duration;

use libp2p::{
    Multiaddr, PeerId, Stream, StreamProtocol,
    core::{
        Endpoint,
        transport::PortUse,
        upgrade::{InboundUpgrade, OutboundUpgrade, UpgradeInfo},
    },
    swarm::{
        ConnectionDenied, ConnectionHandler, ConnectionHandlerEvent, ConnectionId, FromSwarm,
        NetworkBehaviour, NotifyHandler, StreamUpgradeError, SubstreamProtocol, THandler,
        THandlerInEvent, THandlerOutEvent, ToSwarm,
        handler::{
            ConnectionEvent, DialUpgradeError, FullyNegotiatedInbound, FullyNegotiatedOutbound,
        },
    },
};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::{Error, Result};

pub(crate) struct Negotiated {
    pub stream: Stream,
    pub cancellation: CancellationToken,
}

pub(crate) struct Incoming {
    pub peer: PeerId,
    pub protocol: StreamProtocol,
    pub stream: Stream,
    pub cancellation: CancellationToken,
}

pub(crate) struct Open {
    protocol: StreamProtocol,
    reply: oneshot::Sender<Result<Negotiated>>,
}

impl std::fmt::Debug for Open {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Open")
            .field("protocol", &self.protocol)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for Incoming {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Incoming")
            .field("peer", &self.peer)
            .field("protocol", &self.protocol)
            .finish_non_exhaustive()
    }
}

pub(crate) struct Accepted {
    protocol: StreamProtocol,
    stream: Stream,
}

impl std::fmt::Debug for Accepted {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Accepted")
            .field("protocol", &self.protocol)
            .finish_non_exhaustive()
    }
}

/// Negotiation is owned by the selected connection, including its cancellation lease.
/// No transport, authentication, or multiplexing implementation is duplicated here.
pub(crate) struct Behaviour {
    protocols: Vec<StreamProtocol>,
    maximum: usize,
    cancelled: CancellationToken,
    leases: BTreeMap<ConnectionId, (PeerId, CancellationToken)>,
    opens: VecDeque<ToSwarm<Incoming, Open>>,
    incoming: VecDeque<Incoming>,
}

impl Behaviour {
    pub fn new(
        protocols: Vec<StreamProtocol>,
        maximum: usize,
        cancelled: CancellationToken,
    ) -> Self {
        Self {
            protocols,
            maximum,
            cancelled,
            leases: BTreeMap::new(),
            opens: VecDeque::new(),
            incoming: VecDeque::new(),
        }
    }

    pub fn open(
        &mut self,
        peer: PeerId,
        connection: ConnectionId,
        protocol: StreamProtocol,
        reply: oneshot::Sender<Result<Negotiated>>,
    ) {
        if self.opens.len() >= self.maximum {
            let _ = reply.send(Err(Error::Overloaded));
            return;
        }
        let active = self
            .leases
            .get(&connection)
            .is_some_and(|(identity, lease)| *identity == peer && !lease.is_cancelled());
        if !active {
            let _ = reply.send(Err(Error::Closed));
            return;
        }
        self.opens.push_back(ToSwarm::NotifyHandler {
            peer_id: peer,
            handler: NotifyHandler::One(connection),
            event: Open { protocol, reply },
        });
    }

    pub fn revoke(&mut self, peer: PeerId) {
        for (identity, lease) in self.leases.values() {
            if *identity == peer {
                lease.cancel();
            }
        }
    }

    fn handler(&mut self, id: ConnectionId, peer: PeerId) -> Handler {
        let cancellation = self.cancelled.child_token();
        self.leases.insert(id, (peer, cancellation.clone()));
        Handler {
            protocols: self.protocols.clone(),
            maximum: self.maximum,
            cancellation,
            opens: VecDeque::new(),
            incoming: VecDeque::new(),
        }
    }
}

impl NetworkBehaviour for Behaviour {
    type ConnectionHandler = Handler;
    type ToSwarm = Incoming;

    fn handle_established_inbound_connection(
        &mut self,
        id: ConnectionId,
        peer: PeerId,
        _: &Multiaddr,
        _: &Multiaddr,
    ) -> std::result::Result<THandler<Self>, ConnectionDenied> {
        Ok(self.handler(id, peer))
    }

    fn handle_established_outbound_connection(
        &mut self,
        id: ConnectionId,
        peer: PeerId,
        _: &Multiaddr,
        _: Endpoint,
        _: PortUse,
    ) -> std::result::Result<THandler<Self>, ConnectionDenied> {
        Ok(self.handler(id, peer))
    }

    fn on_swarm_event(&mut self, event: FromSwarm) {
        if let FromSwarm::ConnectionClosed(event) = event
            && let Some((_, lease)) = self.leases.remove(&event.connection_id)
        {
            lease.cancel();
        }
    }

    fn on_connection_handler_event(
        &mut self,
        peer: PeerId,
        id: ConnectionId,
        accepted: THandlerOutEvent<Self>,
    ) {
        if self.incoming.len() >= self.maximum {
            return;
        }
        let Some((identity, lease)) = self.leases.get(&id) else {
            return;
        };
        if *identity != peer || lease.is_cancelled() {
            return;
        }
        self.incoming.push_back(Incoming {
            peer,
            protocol: accepted.protocol,
            stream: accepted.stream,
            cancellation: lease.clone(),
        });
    }

    fn poll(&mut self, _: &mut Context<'_>) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        self.leases.retain(|_, (_, lease)| !lease.is_cancelled());
        if let Some(open) = self.opens.pop_front() {
            return Poll::Ready(open);
        }
        if let Some(event) = self.incoming.pop_front() {
            return Poll::Ready(ToSwarm::GenerateEvent(event));
        }
        Poll::Pending
    }
}

pub(crate) struct Handler {
    protocols: Vec<StreamProtocol>,
    maximum: usize,
    cancellation: CancellationToken,
    opens: VecDeque<Open>,
    incoming: VecDeque<Accepted>,
}

impl Drop for Handler {
    fn drop(&mut self) {
        // Cancellation occurs with this exact handler, even if another connection
        // to the same peer is already live or established immediately afterward.
        self.cancellation.cancel();
    }
}

impl ConnectionHandler for Handler {
    type FromBehaviour = Open;
    type ToBehaviour = Accepted;
    type InboundProtocol = Protocols;
    type OutboundProtocol = Protocols;
    type InboundOpenInfo = ();
    type OutboundOpenInfo = Open;

    fn listen_protocol(&self) -> SubstreamProtocol<Self::InboundProtocol> {
        SubstreamProtocol::new(Protocols(self.protocols.clone()), ())
            .with_timeout(Duration::from_secs(10))
    }

    fn on_behaviour_event(&mut self, open: Open) {
        if self.opens.len() >= self.maximum {
            let _ = open.reply.send(Err(Error::Overloaded));
            return;
        }
        self.opens.push_back(open);
    }

    fn poll(
        &mut self,
        _: &mut Context<'_>,
    ) -> Poll<
        ConnectionHandlerEvent<Self::OutboundProtocol, Self::OutboundOpenInfo, Self::ToBehaviour>,
    > {
        while let Some(open) = self.opens.pop_front() {
            if open.reply.is_closed() {
                continue;
            }
            return Poll::Ready(ConnectionHandlerEvent::OutboundSubstreamRequest {
                protocol: SubstreamProtocol::new(Protocols(vec![open.protocol.clone()]), open)
                    .with_timeout(Duration::from_secs(10)),
            });
        }
        if let Some(event) = self.incoming.pop_front() {
            return Poll::Ready(ConnectionHandlerEvent::NotifyBehaviour(event));
        }
        Poll::Pending
    }

    fn on_connection_event(
        &mut self,
        event: ConnectionEvent<
            Self::InboundProtocol,
            Self::OutboundProtocol,
            (),
            Self::OutboundOpenInfo,
        >,
    ) {
        match event {
            ConnectionEvent::FullyNegotiatedInbound(FullyNegotiatedInbound {
                protocol: (stream, protocol),
                ..
            }) => {
                if self.incoming.len() < self.maximum {
                    self.incoming.push_back(Accepted { protocol, stream });
                }
            }
            ConnectionEvent::FullyNegotiatedOutbound(FullyNegotiatedOutbound {
                protocol: (stream, actual),
                info,
            }) => {
                let result = if actual != info.protocol {
                    Err(Error::Protocol("negotiated protocol changed"))
                } else if self.cancellation.is_cancelled() {
                    Err(Error::Closed)
                } else {
                    Ok(Negotiated {
                        stream,
                        cancellation: self.cancellation.clone(),
                    })
                };
                let _ = info.reply.send(result);
            }
            ConnectionEvent::DialUpgradeError(DialUpgradeError { info, error }) => {
                let error = match error {
                    StreamUpgradeError::NegotiationFailed => Error::Unsupported,
                    StreamUpgradeError::Timeout => Error::Timeout,
                    StreamUpgradeError::Io(error) => Error::Io(error),
                    StreamUpgradeError::Apply(never) => match never {},
                };
                let _ = info.reply.send(Err(error));
            }
            _ => {}
        }
    }
}

pub(crate) struct Protocols(Vec<StreamProtocol>);
impl UpgradeInfo for Protocols {
    type Info = StreamProtocol;
    type InfoIter = Vec<StreamProtocol>;
    fn protocol_info(&self) -> Self::InfoIter {
        self.0.clone()
    }
}
impl<C> InboundUpgrade<C> for Protocols {
    type Output = (C, StreamProtocol);
    type Error = Infallible;
    type Future = Ready<std::result::Result<Self::Output, Self::Error>>;
    fn upgrade_inbound(self, socket: C, protocol: Self::Info) -> Self::Future {
        ready(Ok((socket, protocol)))
    }
}
impl<C> OutboundUpgrade<C> for Protocols {
    type Output = (C, StreamProtocol);
    type Error = Infallible;
    type Future = Ready<std::result::Result<Self::Output, Self::Error>>;
    fn upgrade_outbound(self, socket: C, protocol: Self::Info) -> Self::Future {
        ready(Ok((socket, protocol)))
    }
}
