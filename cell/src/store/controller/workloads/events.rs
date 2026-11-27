use cell_model::{
    InstanceId, RevisionId,
    time::UnixMillis,
    workload::{Replica, State, Workload},
};
use rusqlite::{Connection, OptionalExtension};
use serde_json::{Value, json};

use super::StoreError;
use crate::store::controller::ledgers::{events_name, record_event};

const EVENTS_ENABLED: &str =
    "SELECT json_extract(record, '$.spec.events') FROM workload_revisions WHERE id = ?1";

pub(crate) fn record_changes(
    connection: &Connection,
    old: &Workload,
    new: &Workload,
) -> Result<(), StoreError> {
    let enabled: Option<bool> = connection
        .query_row(EVENTS_ENABLED, [new.revision], |row| row.get(0))
        .optional()?
        .flatten();
    if enabled != Some(true) {
        return Ok(());
    }

    fn bound(replica: &Replica) -> Option<InstanceId> {
        match replica.state {
            State::Bound { instance } => Some(instance),
            _ => None,
        }
    }

    fn phase(replica: &Replica) -> Result<Option<(RevisionId, Value)>, StoreError> {
        replica
            .rollout
            .as_ref()
            .map(|rollout| {
                Ok((
                    rollout.selection.revision,
                    serde_json::to_value(&rollout.phase)?["kind"].clone(),
                ))
            })
            .transpose()
    }
    let mut events = Vec::new();
    if old.revision != new.revision {
        events.push(json!({ "kind": "revision", "revision": new.revision }));
    }

    for replica in &new.replicas {
        let before = old.replicas.iter().find(|old| old.id == replica.id);
        if let Some(instance) = bound(replica)
            && before.and_then(bound) != Some(instance)
        {
            events.push(json!({
                "kind": "replica", "replica": replica.id, "ordinal": replica.ordinal,
                "revision": replica.revision, "instance": instance,
            }));
        }

        let current = phase(replica)?;
        if let Some((revision, kind)) = &current
            && before.map(phase).transpose()?.flatten().as_ref() != current.as_ref()
        {
            events.push(json!({
                "kind": "rollout", "replica": replica.id, "ordinal": replica.ordinal,
                "revision": revision, "phase": kind,
            }));
        }
    }

    for replica in &old.replicas {
        if !new.replicas.iter().any(|new| new.id == replica.id) {
            events.push(json!({
                "kind": "replica_removed", "replica": replica.id, "ordinal": replica.ordinal,
            }));
        }
    }

    let name = events_name(&new.name);
    let now = UnixMillis::now();
    for event in events {
        record_event(connection, &name, event, now)?;
    }
    Ok(())
}
