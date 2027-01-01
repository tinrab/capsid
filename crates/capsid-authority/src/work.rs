use std::{collections::BTreeSet, io::Read};

use capsid_database::{Result, records};
use capsid_model::{FunctionId, InstanceId, NodeId, WorkloadId};
use rusqlite::{
    Connection, Row,
    fallible_streaming_iterator::FallibleStreamingIterator as _,
    hooks::Action,
    session::{ChangesetItem, ChangesetIter},
};

use crate::commits::Commits;

const INSTANCE_WORKER: &str = "SELECT id, node FROM instances WHERE id = ?1";

const ENDED: &str = "
    SELECT EXISTS(
        SELECT 1 FROM instances WHERE id = ?1 AND state IN ('stopped', 'failed', 'interrupted', 'removed')
    )";

// The tables whose rows belong to a worker, with the worker of one row.
const HOSTED: [(&str, &str); 3] = [
    ("volumes", "SELECT node FROM volumes WHERE id = ?1"),
    (
        "gpu_withdrawals",
        "SELECT node FROM gpu_withdrawals WHERE uuid = ?1",
    ),
    // The worker that is to get the image of a sandbox.
    (
        "relocations",
        "SELECT json_extract(record, '$.state.node') FROM relocations
         WHERE id = ?1 AND state = 'preparing'",
    ),
];

// The tables whose rows belong to an instance and decide the next command that
// its worker, or one that it left, gets, with the instance and workers of one
// row.
const OWNED: [(&str, &str); 6] = [
    ("instances", INSTANCE_WORKER),
    (
        "attempt_history",
        "SELECT id, node FROM instances
         WHERE id = (SELECT instance FROM attempt_history WHERE id = ?1)",
    ),
    (
        "remote_management",
        "SELECT id, node FROM instances
         WHERE id = (SELECT instance FROM remote_management WHERE id = ?1)",
    ),
    (
        "checkpoints",
        "SELECT i.id, i.node FROM instances i JOIN checkpoints c ON c.instance = i.id
         WHERE c.id = ?1
         UNION SELECT instance, json_extract(record, '$.holder') FROM checkpoints WHERE id = ?1",
    ),
    (
        "departures",
        "SELECT instance, node FROM departures WHERE instance = ?1",
    ),
    (
        "pool_claims",
        "SELECT id, node FROM instances
         WHERE id = (
            SELECT json_extract(record, '$.state.selection.instance') FROM pool_claims
            WHERE request = ?1
         )",
    ),
];

// The tables that routes to services, between private networks, to durable
// shards, to ledgers, and to the holders of checkpoints come from.
const ROUTED: [&str; 26] = [
    "checkpoints",
    "durable_classes",
    "durable_shards",
    "ledgers",
    "ledger_shards",
    "edge_routes",
    "edge_nodes",
    "shared_addresses",
    // Edges leave shared addresses when their workers are drained.
    "node_policies",
    "api_keys",
    "functions",
    "instances",
    "workloads",
    "workload_replicas",
    "workload_revisions",
    "private_networks",
    "autoscale_policies",
    // What withdraws a person's pass, or a link.
    "route_passes",
    "screen_links",
    "sessions",
    "relationships",
    "roles",
    // Partitions and delays of calls, and faults of ledger replicas.
    "faults",
    // The copies of blobs workers are to make, and where from.
    "blob_holders",
    "blob_workers",
    // What workers may delete.
    "restore_hold",
];

// The tables that decide the next step of a workload, with the workloads that
// one row concerns.
const STEPPED: [(&str, &str); 9] = [
    ("workloads", "SELECT id FROM workloads WHERE id = ?1"),
    (
        "workload_replicas",
        "SELECT workload FROM workload_replicas WHERE id = ?1",
    ),
    (
        "workload_sources",
        "SELECT workload FROM workload_revisions WHERE id = ?1",
    ),
    ("job_runs", "SELECT workload FROM job_runs WHERE id = ?1"),
    (
        "job_groups",
        "SELECT workload FROM job_group_members WHERE group_id = ?1",
    ),
    (
        "job_group_members",
        "SELECT workload FROM job_group_members WHERE workload = ?1",
    ),
    (
        "autoscale_policies",
        "SELECT workload FROM autoscale_policies WHERE workload = ?1",
    ),
    (
        "run_intents",
        "SELECT workload FROM workload_launches WHERE request = ?1",
    ),
    (
        "instances",
        "SELECT l.workload FROM workload_launches l
         JOIN instances i ON i.creation_request = l.request
         WHERE i.id = ?1",
    ),
];

// The same for functions.
const CALLED: [(&str, &str); 5] = [
    ("functions", "SELECT id FROM functions WHERE id = ?1"),
    (
        "function_calls",
        "SELECT function FROM function_calls WHERE id = ?1",
    ),
    (
        "function_runners",
        "SELECT function FROM function_runners WHERE request = ?1",
    ),
    (
        "run_intents",
        "SELECT function FROM function_runners WHERE request = ?1",
    ),
    (
        "instances",
        "SELECT r.function FROM function_runners r
         JOIN instances i ON i.creation_request = r.request
         WHERE i.id = ?1",
    ),
];

// The tables that decide where every workload may run.
const SHARED: [&str; 4] = [
    "node_policies",
    "lost_workers",
    "worker_losses",
    "leaving_workers",
];

// The records of one kind that changed since someone last looked, or all of
// them when nobody knows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Changed<T> {
    All,

    Only(BTreeSet<T>),
}

impl<T> Default for Changed<T> {
    fn default() -> Self {
        Self::Only(BTreeSet::new())
    }
}

impl<T: Ord> Changed<T> {
    pub fn is_empty(&self) -> bool {
        matches!(self, Self::Only(changed) if changed.is_empty())
    }

    pub fn contains(&self, id: &T) -> bool {
        match self {
            Self::All => true,
            Self::Only(changed) => changed.contains(id),
        }
    }

    pub fn add(&mut self, id: T) {
        if let Self::Only(changed) = self {
            changed.insert(id);
        }
    }

    pub fn merge(&mut self, other: Self) {
        match (&mut *self, other) {
            (Self::Only(own), Self::Only(other)) => own.extend(other),
            _ => *self = Self::All,
        }
    }
}

// Tells the workers, workloads, functions, and routes that a committed change
// concerns. The rows are read after the commit, so a row that is gone concerns
// nobody.
pub(crate) fn publish(connection: &Connection, commits: &Commits, changeset: &[u8]) -> Result<()> {
    let mut input = changeset;
    let reader: &mut dyn Read = &mut input;
    let mut changes = ChangesetIter::start_strm(&reader)?;
    let mut routed = false;
    while let Some(change) = changes.next()? {
        let operation = change.op()?;
        let table = operation.table_name();
        routed |= ROUTED.contains(&table);
        if SHARED.contains(&table) {
            commits.workloads_changed(Changed::All);
            commits.functions_changed(Changed::All);
            commits.room_made();
        } else if let Some((_, concerned)) = STEPPED.iter().find(|(name, _)| *name == table)
            && let Some(key) = key(change)?
        {
            let workloads = records::values::<WorkloadId>(connection, concerned, [key])?;
            commits.workloads_changed(Changed::Only(workloads.into_iter().collect()));
        }

        if let Some((_, concerned)) = CALLED.iter().find(|(name, _)| *name == table)
            && let Some(key) = key(change)?
        {
            let functions = records::values::<FunctionId>(connection, concerned, [key])?;
            commits.functions_changed(Changed::Only(functions.into_iter().collect()));
        }

        if let Some((_, owner)) = OWNED.iter().find(|(name, _)| *name == table) {
            let Some(key) = key(change)? else {
                continue;
            };
            for (instance, node) in records::rows(connection, owner, [&key], owned)? {
                commits.instance_changed(node, instance);
            }

            if table == "instances" && records::exists(connection, ENDED, [&key])? {
                commits.room_made();
            }
        } else if let Some((_, worker)) = HOSTED.iter().find(|(name, _)| *name == table)
            && let Some(key) = key(change)?
            && let Some(node) = records::value::<NodeId>(connection, worker, [key])?
        {
            commits.worker_changed(node);
        }
    }

    if routed {
        commits.routes_changed();
    }
    Ok(())
}

fn owned(row: &Row<'_>) -> rusqlite::Result<(InstanceId, NodeId)> {
    Ok((row.get(0)?, row.get(1)?))
}

// The first column, which is the primary key of every table read here.
fn key(change: &ChangesetItem) -> Result<Option<String>> {
    let value = match change.op()?.code() {
        Action::SQLITE_INSERT => change.new_value(0)?,
        Action::SQLITE_UPDATE => change.old_value(0)?,
        _ => return Ok(None),
    };
    Ok(value.as_str().ok().map(str::to_owned))
}
