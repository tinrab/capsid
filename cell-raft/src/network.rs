//! Raft RPCs as serializable requests, carried by any [`Transport`].

use std::{future::Future, io};

use openraft::{
    error::{InstallSnapshotError, RPCError, RaftError, RemoteError, Unreachable},
    network::{RPCOption, RaftNetwork, RaftNetworkFactory},
    raft::{
        AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
        InstallSnapshotResponse, VoteRequest, VoteResponse,
    },
};
use serde::{Deserialize, Serialize};

use crate::{BasicNode, NodeId, Raft, TypeConfig};

/// One Raft RPC.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Request {
    /// Replicate entries or heartbeat.
    AppendEntries(AppendEntriesRequest<TypeConfig>),
    /// Request a vote.
    Vote(VoteRequest<NodeId>),
    /// Send one snapshot chunk.
    InstallSnapshot(InstallSnapshotRequest<TypeConfig>),
}

/// The receiving member's reply to one [`Request`].
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Response {
    /// Reply to [`Request::AppendEntries`].
    AppendEntries(Result<AppendEntriesResponse<NodeId>, RaftError<NodeId>>),
    /// Reply to [`Request::Vote`].
    Vote(Result<VoteResponse<NodeId>, RaftError<NodeId>>),
    /// Reply to [`Request::InstallSnapshot`].
    InstallSnapshot(
        Result<InstallSnapshotResponse<NodeId>, RaftError<NodeId, InstallSnapshotError>>,
    ),
}

/// Delivers a request to another member and returns its response. Delivery
/// failure is an `io::Error`; Raft retries and tolerates loss and reordering.
pub trait Transport: Clone + Send + Sync + 'static {
    /// Send `request` to member `target` at `node`.
    fn call(
        &self,
        target: NodeId,
        node: &BasicNode,
        request: Request,
    ) -> impl Future<Output = io::Result<Response>> + Send;
}

/// Handle a request that arrived from another member.
pub async fn serve(raft: &Raft, request: Request) -> Response {
    match request {
        Request::AppendEntries(request) => {
            Response::AppendEntries(raft.append_entries(request).await)
        }
        Request::Vote(request) => Response::Vote(raft.vote(request).await),
        Request::InstallSnapshot(request) => {
            Response::InstallSnapshot(raft.install_snapshot(request).await)
        }
    }
}

/// Connects members through a [`Transport`].
pub struct Network<T> {
    transport: T,
}

impl<T> Network<T> {
    /// Use `transport` for every peer.
    pub fn new(transport: T) -> Self {
        Self { transport }
    }
}

/// One peer connection.
pub struct Connection<T> {
    transport: T,
    target: NodeId,
    node: BasicNode,
}

impl<T: Transport> RaftNetworkFactory<TypeConfig> for Network<T> {
    type Network = Connection<T>;

    async fn new_client(&mut self, target: NodeId, node: &BasicNode) -> Self::Network {
        Connection {
            transport: self.transport.clone(),
            target,
            node: node.clone(),
        }
    }
}

fn unexpected<E: std::error::Error>() -> RPCError<NodeId, BasicNode, E> {
    RPCError::Unreachable(Unreachable::new(&io::Error::other(
        "raft peer returned a mismatched response",
    )))
}

impl<T: Transport> Connection<T> {
    async fn send<E: std::error::Error>(
        &self,
        request: Request,
    ) -> Result<Response, RPCError<NodeId, BasicNode, E>> {
        self.transport
            .call(self.target, &self.node, request)
            .await
            .map_err(|error| RPCError::Unreachable(Unreachable::new(&error)))
    }
}

impl<T: Transport> RaftNetwork<TypeConfig> for Connection<T> {
    async fn append_entries(
        &mut self,
        request: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<NodeId>, RPCError<NodeId, BasicNode, RaftError<NodeId>>> {
        match self.send(Request::AppendEntries(request)).await? {
            Response::AppendEntries(result) => {
                result.map_err(|error| RPCError::RemoteError(RemoteError::new(self.target, error)))
            }
            _ => Err(unexpected()),
        }
    }

    async fn install_snapshot(
        &mut self,
        request: InstallSnapshotRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<NodeId>,
        RPCError<NodeId, BasicNode, RaftError<NodeId, InstallSnapshotError>>,
    > {
        match self.send(Request::InstallSnapshot(request)).await? {
            Response::InstallSnapshot(result) => {
                result.map_err(|error| RPCError::RemoteError(RemoteError::new(self.target, error)))
            }
            _ => Err(unexpected()),
        }
    }

    async fn vote(
        &mut self,
        request: VoteRequest<NodeId>,
        _option: RPCOption,
    ) -> Result<VoteResponse<NodeId>, RPCError<NodeId, BasicNode, RaftError<NodeId>>> {
        match self.send(Request::Vote(request)).await? {
            Response::Vote(result) => {
                result.map_err(|error| RPCError::RemoteError(RemoteError::new(self.target, error)))
            }
            _ => Err(unexpected()),
        }
    }
}
