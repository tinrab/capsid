#![expect(
    clippy::result_large_err,
    reason = "openraft's storage and network traits fix these error types"
)]

mod command;
mod database;
mod error;
mod log;
mod network;
mod snapshot;

use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};

use capsid_core::millis;
pub use command::{Command, Outcome};
pub use database::{
    LogEnd, Restored, applied_index, backup, backup_index, caught_up, compact, log_end,
    replicated_tables, restore, salvage, seed,
};
pub use error::{Error, Result};
pub use log::LogStore;
pub use network::{Request, Response, Transport, serve};
pub use openraft::{BasicNode, ChangeMembers, ServerState};
use openraft::{Config, SnapshotPolicy};
use tokio::fs::File;

use crate::{database::DatabaseStore, network::Network};

openraft::declare_raft_types!(
    pub TypeConfig:
        D = Command,
        R = Outcome,
        SnapshotData = File,
);

pub type MemberId = u64;

pub type Raft = openraft::Raft<TypeConfig>;

pub type Metrics = openraft::RaftMetrics<MemberId, BasicNode>;

// A member that installs a snapshot writes every database to disk first. One
// that runs out of time starts over, and never catches up.
pub const INSTALL_TIMEOUT: Duration = Duration::from_secs(30);

// The entries one request carries. A request that a follower doesn't answer
// within a heartbeat is sent again whole, so a larger one might never succeed.
const MAX_ENTRIES: u64 = 64;

#[derive(Debug, Clone, Copy)]
pub struct Timing {
    // Also how long a follower has to store the entries of one request.
    pub heartbeat: Duration,

    pub election: Duration,

    pub snapshot_entries: u64,
}

#[cfg(test)]
mod testing;

pub async fn start<T: Transport>(
    id: MemberId,
    log: &Path,
    databases: &[(&str, &Path)],
    transport: T,
    timing: Timing,
) -> Result<Raft> {
    let store = DatabaseStore::open(databases, log)?;
    let election = millis(timing.election);
    let config = Config {
        cluster_name: "capsid".into(),
        heartbeat_interval: millis(timing.heartbeat),
        election_timeout_min: election,
        election_timeout_max: election.saturating_mul(2),
        install_snapshot_timeout: millis(INSTALL_TIMEOUT),
        max_payload_entries: MAX_ENTRIES,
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

pub async fn initialize(raft: &Raft, voters: BTreeMap<MemberId, BasicNode>) -> Result<()> {
    Ok(raft.initialize(voters).await?)
}

pub async fn propose(raft: &Raft, command: Command) -> Result<Outcome> {
    Ok(raft.client_write(command).await?.data)
}

// Applies every change the leader committed before this call, so a read from
// this member afterwards sees them. A follower asks the leader for its commit
// index; the leader confirms its own with a quorum.
pub async fn read_index<T: Transport>(raft: &Raft, transport: &T) -> Result<()> {
    let (member, leader, node) = {
        let metrics = raft.metrics();
        let metrics = metrics.borrow();
        let leader = metrics.current_leader.ok_or(Error::NoLeader)?;
        let node = metrics
            .membership_config
            .membership()
            .get_node(&leader)
            .cloned()
            .ok_or(Error::NoLeader)?;
        (metrics.id, leader, node)
    };
    if leader == member {
        raft.ensure_linearizable().await?;
        return Ok(());
    }

    let index = match transport.call(leader, &node, Request::ReadIndex).await? {
        Response::ReadIndex(result) => result?,
        _ => return Err(Error::unexpected_reply("the leader")),
    };
    if index.is_some() {
        raft.wait(None)
            .applied_index_at_least(index, "read index")
            .await
            .map_err(Error::Wait)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
