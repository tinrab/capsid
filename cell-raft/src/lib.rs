#![expect(
    clippy::result_large_err,
    reason = "openraft's storage and network traits fix these error types"
)]

mod command;
mod database;
mod encoding;
mod error;
mod log;
mod network;
mod snapshot;

use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};

pub use command::{Command, Outcome};
pub use database::{applied_index, caught_up, replicated_tables};
pub use error::{Error, Result};
pub use log::LogStore;
pub use network::{Request, Response, Transport, serve};
pub use openraft::{BasicNode, ChangeMembers, ServerState};
use openraft::{Config, SnapshotPolicy};

use database::DatabaseStore;
use network::Network;

openraft::declare_raft_types!(

    pub TypeConfig:
        D = Command,
        R = Outcome,
        SnapshotData = tokio::fs::File,
);

pub type NodeId = u64;

pub type Raft = openraft::Raft<TypeConfig>;

#[derive(Debug, Clone, Copy)]
pub struct Timing {
    pub heartbeat: Duration,

    pub election: Duration,

    pub snapshot_entries: u64,
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

pub async fn start<T: Transport>(
    id: NodeId,
    log: &Path,
    databases: &[(&str, &Path)],
    transport: T,
    timing: Timing,
) -> Result<Raft> {
    let store = DatabaseStore::open(databases, log)?;
    let election = millis(timing.election);
    let config = Config {
        cluster_name: "cell".into(),
        heartbeat_interval: millis(timing.heartbeat),
        election_timeout_min: election,
        election_timeout_max: election.saturating_mul(2),
        snapshot_policy: SnapshotPolicy::LogsSinceLast(timing.snapshot_entries),
        max_in_snapshot_log_to_keep: 0,
        ..Default::default()
    }
    .validate()?;
    let raft = Raft::new(
        id,
        Arc::new(config),
        Network::new(transport),
        LogStore::open(log)?,
        store,
    )
    .await?;
    Ok(raft)
}

pub async fn initialize(raft: &Raft, voters: BTreeMap<NodeId, BasicNode>) -> Result<()> {
    Ok(raft.initialize(voters).await?)
}

pub async fn propose(raft: &Raft, command: Command) -> Result<Outcome> {
    Ok(raft.client_write(command).await?.data)
}

#[cfg(test)]
mod testing;

#[cfg(test)]
mod tests;
