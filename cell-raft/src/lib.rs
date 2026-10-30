//! Replicated, durable command log for Cell controllers.
//!
//! A group replicates JSON commands through Raft and applies each committed
//! command, in log order, to a deterministic [`Machine`]. The log lives in one
//! SQLite file per member, and its latest snapshot in a file beside it. A
//! group of one commits locally.
#![expect(
    clippy::result_large_err,
    reason = "openraft's storage and network traits fix these error types"
)]

use std::{collections::BTreeMap, io, path::Path, sync::Arc};

pub use openraft::{BasicNode, ChangeMembers, ServerState};
use openraft::{Config, error::ClientWriteError, storage::RaftStateMachine};

mod base64;
mod database;
mod log;
mod machine;
mod network;
mod snapshot;
#[cfg(test)]
mod tests;

pub use database::{
    APPLIED_TABLE, DatabaseStore, REJECTED, applied_index, caught_up, changeset_command,
};
pub use log::LogStore;
pub use machine::{Machine, MachineStore};
pub use network::{Network, Request, Response, Transport, serve};

openraft::declare_raft_types!(
    /// Raft types used by every Cell group.
    pub TypeConfig:
        D = String,
        R = String,
        SnapshotData = tokio::fs::File,
);

/// Member identity within one group.
pub type NodeId = u64;
/// A running group member.
pub type Raft = openraft::Raft<TypeConfig>;

/// Timing for one group. Elections must be much slower than heartbeats.
#[derive(Debug, Clone, Copy)]
pub struct Timing {
    /// Leader heartbeat interval in milliseconds.
    pub heartbeat_millis: u64,
    /// Lower bound of the randomized election timeout in milliseconds.
    pub election_millis: u64,
    /// Build a snapshot after this many applied entries.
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

/// Start a member whose state machine is an in-memory [`Machine`], persisted
/// through snapshots in its log database at `path`. A new database starts
/// empty; call [`initialize`] on exactly one member of a new group.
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

/// Start a member whose state machine is the named SQLite `databases`, with
/// its log at `path`. Commands are changesets ([`changeset_command`]).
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

/// Form a new group from its initial voters.
pub async fn initialize(raft: &Raft, voters: BTreeMap<NodeId, BasicNode>) -> io::Result<()> {
    raft.initialize(voters).await.map_err(io::Error::other)
}

/// Whether an error from [`propose`] certainly means the command was not
/// accepted, because this member is not the leader.
pub fn rejected_as_follower(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::NotConnected
}

/// Replicate one command and return the machine's reply once it is applied.
///
/// Fails with `NotConnected` on a follower, naming the leader when known. A
/// timeout or lost leadership leaves the outcome uncertain; callers retry with
/// an idempotent command.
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
