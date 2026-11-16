use std::{error::Error, future::Future, io};

use openraft::{
    SnapshotMeta, Vote,
    error::{InstallSnapshotError, RPCError, RaftError, RemoteError, Unreachable},
    network::{RPCOption, RaftNetwork, RaftNetworkFactory},
    raft::{
        AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
        InstallSnapshotResponse, VoteRequest, VoteResponse,
    },
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{BasicNode, NodeId, Raft, TypeConfig, base64};

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Request {
    AppendEntries(AppendEntriesRequest<TypeConfig>),

    Vote(VoteRequest<NodeId>),

    InstallSnapshot(Chunk),
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Chunk {
    vote: Vote<NodeId>,
    meta: SnapshotMeta<NodeId, BasicNode>,
    offset: u64,
    #[serde(serialize_with = "encode", deserialize_with = "decode")]
    data: Vec<u8>,
    done: bool,
}

fn encode<S: Serializer>(data: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&base64::encode(data))
}

fn decode<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
    let text = String::deserialize(deserializer)?;
    base64::decode(&text).map_err(serde::de::Error::custom)
}

impl From<InstallSnapshotRequest<TypeConfig>> for Chunk {
    fn from(request: InstallSnapshotRequest<TypeConfig>) -> Self {
        Self {
            vote: request.vote,
            meta: request.meta,
            offset: request.offset,
            data: request.data,
            done: request.done,
        }
    }
}

impl From<Chunk> for InstallSnapshotRequest<TypeConfig> {
    fn from(chunk: Chunk) -> Self {
        Self {
            vote: chunk.vote,
            meta: chunk.meta,
            offset: chunk.offset,
            data: chunk.data,
            done: chunk.done,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Response {
    AppendEntries(Result<AppendEntriesResponse<NodeId>, RaftError<NodeId>>),

    Vote(Result<VoteResponse<NodeId>, RaftError<NodeId>>),

    InstallSnapshot(
        Result<InstallSnapshotResponse<NodeId>, RaftError<NodeId, InstallSnapshotError>>,
    ),
}

pub trait Transport: Clone + Send + Sync + 'static {
    fn call(
        &self,
        target: NodeId,
        node: &BasicNode,
        request: Request,
    ) -> impl Future<Output = io::Result<Response>> + Send;
}

pub async fn serve(raft: &Raft, request: Request) -> Response {
    match request {
        Request::AppendEntries(request) => {
            Response::AppendEntries(raft.append_entries(request).await)
        }
        Request::Vote(request) => Response::Vote(raft.vote(request).await),
        Request::InstallSnapshot(chunk) => {
            Response::InstallSnapshot(raft.install_snapshot(chunk.into()).await)
        }
    }
}

pub struct Network<T> {
    transport: T,
}

impl<T> Network<T> {
    pub fn new(transport: T) -> Self {
        Self { transport }
    }
}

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

fn unexpected<E: Error>() -> RPCError<NodeId, BasicNode, E> {
    RPCError::Unreachable(Unreachable::new(&io::Error::other(
        "raft peer returned a mismatched response",
    )))
}

impl<T: Transport> Connection<T> {
    async fn send<E: Error>(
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
        match self.send(Request::InstallSnapshot(request.into())).await? {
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
