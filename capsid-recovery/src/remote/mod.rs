use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, DesiredState, InstanceId, NodeId, VolumeId, volume::State, worker::CleanupState,
};
use capsid_store::OfflineDatabase;
use serde::Serialize;

use crate::Blocker;

#[derive(Debug, Serialize)]
pub struct RemoteInstance {
    pub node: NodeId,

    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub cleanup: Option<CleanupState>,
}

#[derive(Debug, Serialize)]
pub struct RemoteVolume {
    pub node: NodeId,

    pub volume: VolumeId,

    pub attempt: AttemptId,

    pub state: State,
}

pub(crate) fn inspect(
    root: &StateRoot,
    blockers: &mut Vec<Blocker>,
) -> Result<Vec<RemoteInstance>> {
    let path = root.controller_db();
    let database = OfflineDatabase::open(&path)?;
    capsid_authority::check_recovery_projection(database.connection(), &path)?;
    let instances = database.instances()?;
    let mut dependencies = Vec::new();
    for instance in instances {
        // Nothing of it is on its worker yet.
        if instance.arrived {
            continue;
        }

        let node = instance.worker;
        let recovered = database.recovery_ownership(&instance)?;
        let cleanup = recovered.ownership.map(|ownership| ownership.cleanup);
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

        for attempt in recovered.collection {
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

    // Its resources there go once it has landed elsewhere.
    dependencies.extend(
        database
            .list_departed_instances()?
            .into_iter()
            .map(|(instance, _)| RemoteInstance {
                node: instance.worker,
                instance: instance.id,
                attempt: instance.attempt,
                cleanup: Some(CleanupState::TerminationConfirmed),
            }),
    );

    let leases = database.remote_management()?;
    for lease in leases.into_iter().filter(|lease| !lease.state.released()) {
        blockers.push(Blocker::RemoteManagement {
            node: lease.node,
            instance: lease.intent.instance,
            attempt: lease.intent.id,
        });
    }
    Ok(dependencies)
}

#[cfg(test)]
mod tests;
