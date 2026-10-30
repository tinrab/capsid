//! Read accepted remote ownership without connecting to or reconciling workers.

use super::{Blocker, RecordKey, records};
use crate::{
    domain::{AttemptId, CleanupState, DesiredState, Instance, InstanceId, NodeId, VolumeId},
    store::{self, ManagementLease},
    versions,
    volume::VolumeState,
};
use rusqlite::{Connection, OpenFlags};
use serde::Serialize;
use std::{io, path::Path};

#[cfg(test)]
mod tests;

/// A retained remote execution environment and its last accepted cleanup proof.
#[derive(Debug, Serialize)]
pub struct RemoteInstance {
    /// Enrolled worker whose state must be preserved separately.
    pub node: NodeId,
    /// Application identity.
    pub instance: InstanceId,
    /// Current attempt identity.
    pub attempt: AttemptId,
    /// Absent when the current attempt has no matching accepted ownership proof.
    pub cleanup: Option<CleanupState>,
}

/// Named storage preserved on a worker independently of application lifetimes.
#[derive(Debug, Serialize)]
pub struct RemoteVolume {
    /// Enrolled worker whose disk and journal must be preserved separately.
    pub node: NodeId,
    /// Stable named-volume identity.
    pub volume: VolumeId,
    /// Original provisioning attempt.
    pub attempt: AttemptId,
    /// Accepted state; local filesystem absence cannot advance remote cleanup.
    pub state: VolumeState,
}

impl RecordKey for ManagementLease {
    fn key(&self) -> String {
        self.intent.id.to_string()
    }
}

pub(super) fn inspect(root: &Path, blockers: &mut Vec<Blocker>) -> io::Result<Vec<RemoteInstance>> {
    let path = root.join("controller.db");
    let connection = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(io::Error::other)?;
    store::check_recovery_projection(&connection, &path).map_err(io::Error::other)?;
    let (_, instances): (_, Vec<Instance>) = records(
        &path,
        versions::STATE,
        "SELECT id,record FROM instances WHERE json_extract(record,'$.worker') IS
            NOT NULL ORDER BY id",
    )?;
    let mut dependencies = Vec::new();
    for instance in instances {
        let node = instance
            .worker
            .ok_or_else(|| io::Error::other("remote instance has no worker"))?;
        let (ownership, collection) =
            store::recovery_ownership(&connection, &instance).map_err(io::Error::other)?;
        let cleanup = ownership.map(|ownership| ownership.cleanup);
        let quiescent = match instance.desired {
            DesiredState::Running => false,
            DesiredState::Stopped => {
                cleanup.is_some_and(|cleanup| cleanup != CleanupState::Pending)
            }
            DesiredState::Absent => cleanup == Some(CleanupState::ResourcesRemoved),
        };
        if !quiescent {
            blockers.push(Blocker::RemoteExecution {
                node,
                instance: instance.id,
                attempt: instance.attempt,
            });
        }
        for attempt in collection {
            blockers.push(Blocker::RemoteHistory {
                node,
                instance: instance.id,
                attempt,
            });
        }
        if cleanup != Some(CleanupState::ResourcesRemoved) || !quiescent {
            dependencies.push(RemoteInstance {
                node,
                instance: instance.id,
                attempt: instance.attempt,
                cleanup,
            });
        }
    }
    let (_, leases): (_, Vec<ManagementLease>) = records(
        &path,
        versions::STATE,
        "SELECT id,record FROM remote_management ORDER BY id",
    )?;
    for lease in leases.into_iter().filter(|lease| !lease.state.released()) {
        blockers.push(Blocker::RemoteManagement {
            node: lease.node,
            instance: lease.intent.instance,
            attempt: lease.intent.id,
        });
    }
    Ok(dependencies)
}
