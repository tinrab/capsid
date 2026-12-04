use capsid_model::{
    InstanceId, ReplicaId, RevisionId,
    workload::{Replica, State, UpdatePhase, Workload},
};
use rusqlite::OptionalExtension;
use serde::Serialize;

use crate::controller::workloads::StoreError;
use crate::{
    authority::Transaction,
    controller::ledgers::{events_name, record_event},
};

const EVENTS_ENABLED: &str =
    "SELECT json_extract(record, '$.spec.events') FROM workload_revisions WHERE id = ?1";

#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Event {
    Revision {
        revision: RevisionId,
    },

    Replica {
        replica: ReplicaId,

        ordinal: u16,

        revision: RevisionId,

        instance: InstanceId,
    },

    Rollout {
        replica: ReplicaId,

        ordinal: u16,

        revision: RevisionId,

        phase: Phase,
    },

    ReplicaRemoved {
        replica: ReplicaId,

        ordinal: u16,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Preparing,

    Starting,

    Switching,

    Draining,

    Retiring,

    Aborting,

    Succeeded,

    Failed,
}

impl From<&UpdatePhase> for Phase {
    fn from(phase: &UpdatePhase) -> Self {
        match phase {
            UpdatePhase::Preparing { .. } => Self::Preparing,
            UpdatePhase::Starting { .. } => Self::Starting,
            UpdatePhase::Switching => Self::Switching,
            UpdatePhase::Draining { .. } => Self::Draining,
            UpdatePhase::Retiring => Self::Retiring,
            UpdatePhase::Aborting { .. } => Self::Aborting,
            UpdatePhase::Succeeded => Self::Succeeded,
            UpdatePhase::Failed { .. } => Self::Failed,
        }
    }
}

fn bound(replica: &Replica) -> Option<InstanceId> {
    match replica.state {
        State::Bound { instance } => Some(instance),
        _ => None,
    }
}

fn rollout_phase(replica: &Replica) -> Option<(RevisionId, Phase)> {
    replica
        .rollout
        .as_ref()
        .map(|rollout| (rollout.selection.revision, Phase::from(&rollout.phase)))
}

pub(crate) fn record_changes(
    tx: &Transaction<'_>,
    old: &Workload,
    new: &Workload,
) -> Result<(), StoreError> {
    let enabled: Option<bool> = tx
        .query_row(EVENTS_ENABLED, [new.revision], |row| row.get(0))
        .optional()?
        .flatten();
    if enabled != Some(true) {
        return Ok(());
    }

    let mut events = Vec::new();
    if old.revision != new.revision {
        events.push(Event::Revision {
            revision: new.revision,
        });
    }

    for replica in &new.replicas {
        let before = old.replicas.iter().find(|old| old.id == replica.id);
        if let Some(instance) = bound(replica)
            && before.and_then(bound) != Some(instance)
        {
            events.push(Event::Replica {
                replica: replica.id,
                ordinal: replica.ordinal,
                revision: replica.revision,
                instance,
            });
        }

        let current = rollout_phase(replica);
        if let Some((revision, phase)) = current
            && before.and_then(rollout_phase) != current
        {
            events.push(Event::Rollout {
                replica: replica.id,
                ordinal: replica.ordinal,
                revision,
                phase,
            });
        }
    }

    for replica in &old.replicas {
        if !new.replicas.iter().any(|new| new.id == replica.id) {
            events.push(Event::ReplicaRemoved {
                replica: replica.id,
                ordinal: replica.ordinal,
            });
        }
    }

    let name = events_name(&new.name);
    let now = tx.clock().wall();
    for event in events {
        record_event(tx, new.project, &name, serde_json::to_value(event)?, now)?;
    }
    Ok(())
}
