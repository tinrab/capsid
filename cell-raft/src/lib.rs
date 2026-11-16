#![expect(
    clippy::result_large_err,
    reason = "openraft's storage and network traits fix these error types"
)]

mod base64;
mod database;
mod log;
mod machine;
mod network;
mod snapshot;

use std::{collections::BTreeMap, io, path::Path, sync::Arc};

pub use openraft::{BasicNode, ChangeMembers, ServerState};
use openraft::{Config, error::ClientWriteError, storage::RaftStateMachine};

pub use database::{
    APPLIED_TABLE, DatabaseStore, REJECTED, applied_index, caught_up, changeset_command,
};
pub use log::LogStore;
pub use machine::{Machine, MachineStore};
pub use network::{Network, Request, Response, Transport, serve};

openraft::declare_raft_types!(

    pub TypeConfig:
        D = String,
        R = String,
        SnapshotData = tokio::fs::File,
);

pub type NodeId = u64;

pub type Raft = openraft::Raft<TypeConfig>;

#[derive(Debug, Clone, Copy)]
pub struct Timing {
    pub heartbeat_millis: u64,

    pub election_millis: u64,

    pub snapshot_entries: u64,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            heartbeat_millis: 250,
            election_millis: 1500,
            snapshot_entries: 10_000,
        }
    }
}

pub async fn start<M: Machine, T: Transport>(
    id: NodeId,
    path: &Path,
    machine: M,
    transport: T,
    timing: Timing,
) -> io::Result<(Raft, MachineStore<M>)> {
    let store = MachineStore::open(path, machine)?;
    let raft = launch(id, LogStore::open(path)?, store.clone(), transport, timing).await?;
    Ok((raft, store))
}

pub async fn start_database<T: Transport>(
    id: NodeId,
    path: &Path,
    databases: &[(&str, &Path)],
    transport: T,
    timing: Timing,
) -> io::Result<(Raft, DatabaseStore)> {
    let store = DatabaseStore::open(databases, path)?;
    let log = LogStore::open(path)?.without_committed();
    let raft = launch(id, log, store.clone(), transport, timing).await?;
    Ok((raft, store))
}

async fn launch<S, T>(
    id: NodeId,
    log: LogStore,
    store: S,
    transport: T,
    timing: Timing,
) -> io::Result<Raft>
where
    S: RaftStateMachine<TypeConfig>,
    T: Transport,
{
    let config = Config {
        cluster_name: "cell".into(),
        heartbeat_interval: timing.heartbeat_millis,
        election_timeout_min: timing.election_millis,
        election_timeout_max: timing.election_millis * 2,
        snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(timing.snapshot_entries),
        max_in_snapshot_log_to_keep: 0,
        ..Default::default()
    }
    .validate()
    .map_err(io::Error::other)?;
    Raft::new(id, Arc::new(config), Network::new(transport), log, store)
        .await
        .map_err(io::Error::other)
}

pub async fn initialize(raft: &Raft, voters: BTreeMap<NodeId, BasicNode>) -> io::Result<()> {
    raft.initialize(voters).await.map_err(io::Error::other)
}

pub fn rejected_as_follower(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::NotConnected
}

pub async fn propose(raft: &Raft, command: String) -> io::Result<String> {
    match raft.client_write(command).await {
        Ok(response) => Ok(response.data),
        Err(error) => Err(match error.forward_to_leader::<BasicNode>() {
            Some(forward) => io::Error::new(
                io::ErrorKind::NotConnected,
                match &forward.leader_node {
                    Some(node) => format!("not the leader; leader is {}", node.addr),
                    None => "not the leader; leader unknown".to_owned(),
                },
            ),
            None => match error {
                openraft::error::RaftError::APIError(ClientWriteError::ChangeMembershipError(
                    error,
                )) => io::Error::new(io::ErrorKind::InvalidInput, error.to_string()),
                error => io::Error::other(error.to_string()),
            },
        }),
    }
}

#[cfg(test)]
mod tests;
