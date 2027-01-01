use std::collections::{BTreeMap, BTreeSet};

use capsid_database::{Result, StoreError, records};
use capsid_model::{
    InstanceSpec, Name, NodeId, ProjectId, RequestId, Valid, VolumeMount, WorkloadId,
    time::UnixMillis,
    volume::{Owner, Rebuild, State as VolumeState, Volume},
    workload::{FailoverPolicy, State, Template, Workload},
};
use capsid_placement::Candidate;
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore,
        placement::{self, NewVolumes},
        projects::policy,
        volumes::{VolumeInput, growth, update_volume},
        workloads::{find, update_workload},
    },
    named,
    scope::Scope,
};

const LIST_OWNED_VOLUMES: &str = "
    SELECT record FROM volumes
    WHERE project = ?1 AND state <> 'removed'
        AND json_extract(record, '$.owner.workload') = ?2
    ORDER BY rowid";

// Where the volumes of one replica's claims stand.
#[derive(Debug)]
pub enum ClaimVolumes {
    // Every claim has a ready volume; these mount them.
    Ready {
        mounts: Vec<VolumeMount>,

        rebuild: Option<Rebuild>,
    },

    // A volume is not ready, or another owner holds its name.
    Waiting(String),

    // Some claims have no volume yet. A replica's volumes share a worker, so
    // the missing ones go beside `existing`, or, when there are none, where
    // the replica is placed.
    Missing {
        existing: Vec<Volume>,
    },
}

// The volume with the name `owner` claims, whoever owns it.
fn claimed(connection: &Connection, project: ProjectId, owner: &Owner) -> Result<Option<Volume>> {
    named::get_in(connection, project, &owner.volume_name()?)
}

// Refuses a deploy or scale whose replicas would claim a volume name that
// another owner holds, since adopting it would hand its data to the workload.
pub(crate) fn check_names(
    connection: &Connection,
    project: ProjectId,
    template: &Template,
    replicas: u16,
) -> Result<()> {
    for ordinal in 0..replicas {
        for (owner, _) in template.claims(ordinal) {
            let Some(volume) = claimed(connection, project, &owner)? else {
                continue;
            };
            let name = &volume.spec.name;
            if volume.owner.as_ref() != Some(&owner) {
                return Err(StoreError::conflict(format!(
                    "volume {name} exists and is not this workload's; remove or rename it"
                )));
            }
        }
    }
    Ok(())
}

// Refuses a claim that got smaller, which its volumes can't become.
pub(crate) fn check_sizes(current: &Template, next: &Template) -> Result<()> {
    let shrunk = next.volumes.iter().find(|(name, claim)| {
        current
            .volumes
            .get(*name)
            .is_some_and(|old| old.size_mib > claim.size_mib)
    });
    match shrunk {
        Some((name, _)) => Err(StoreError::conflict(format!(
            "the volumes of claim {name} don't shrink; declare a claim under a new name instead"
        ))),
        None => Ok(()),
    }
}

// Gives the volumes of a workload the size that its claims ask for, those of
// replicas that it is scaled down by too. One that is larger stays so.
pub(crate) fn grow(
    connection: &Connection,
    home: Option<ProjectId>,
    project: ProjectId,
    template: &Template,
    now: UnixMillis,
) -> Result<()> {
    for volume in owned(connection, project, &template.name)? {
        let claim = volume
            .owner
            .as_ref()
            .and_then(|owner| template.volumes.get(&owner.claim));
        if let Some(claim) = claim
            && volume.state != VolumeState::Deleting
        {
            growth::grow(connection, home, volume, claim.size_mib, now)?;
        }
    }
    Ok(())
}

// The volumes a workload's replicas own, whether it still exists or not.
pub(crate) fn owned(
    connection: &Connection,
    project: ProjectId,
    workload: &Name,
) -> Result<Vec<Volume>> {
    records::list(connection, LIST_OWNED_VOLUMES, params![project, workload])
}

// Whether a replica of the active workload that owns `volume` still holds it.
pub(crate) fn held(connection: &Connection, volume: &Volume) -> Result<bool> {
    let Some(owner) = &volume.owner else {
        return Ok(false);
    };
    let found = named::get_in::<Workload>(connection, volume.project, &owner.workload)?;
    Ok(found.is_some_and(|workload| {
        workload
            .replicas
            .iter()
            .any(|replica| replica.ordinal == owner.ordinal && replica.state != State::Removed)
    }))
}

impl ControllerStore {
    // The volumes a replica with `ordinal` mounts for the claims of
    // `template`, found by name in the workload's project.
    pub fn replica_volumes(
        &self,
        workload: &Workload,
        template: &Template,
        ordinal: u16,
    ) -> Result<ClaimVolumes> {
        let mut mounts = Vec::new();
        let mut replaced = BTreeMap::new();
        let mut existing = Vec::new();
        let mut missing = false;
        for (owner, claim) in template.claims(ordinal) {
            let Some(volume) = claimed(&self.connection, workload.project, &owner)? else {
                missing = true;
                continue;
            };
            // Deploys refuse a name another owner holds, but one can be made
            // later, before the replica first starts.
            let name = &volume.spec.name;
            if volume.owner.as_ref() != Some(&owner) {
                return Ok(ClaimVolumes::Waiting(format!(
                    "volume {name} exists and is not this workload's; remove or rename it"
                )));
            }

            let waiting = match &volume.state {
                VolumeState::Ready => None,
                VolumeState::Creating => Some(format!("volume {name} is being created")),
                VolumeState::Failed { reason } => Some(format!(
                    "volume {name} failed: {reason}; remove it to make a new one"
                )),
                VolumeState::Lost => Some(format!(
                    "volume {name} was lost with its worker; a move restores it from a backup"
                )),
                VolumeState::Deleting | VolumeState::Removed => {
                    Some(format!("volume {name} is being removed"))
                }
            };
            if let Some(reason) = waiting {
                return Ok(ClaimVolumes::Waiting(reason));
            }

            if volume.replaced > 0 {
                replaced.insert(claim.path.clone(), volume.replaced);
            }

            mounts.push(VolumeMount {
                volume: volume.id,
                target: claim.path.clone(),
                read_only: false,
            });
            existing.push(volume);
        }

        if missing {
            return Ok(ClaimVolumes::Missing { existing });
        }

        let rebuild = template.rebuilds().then(|| Rebuild {
            leased: workload.failover == FailoverPolicy::ReplaceUnreachable,
            replaced,
        });
        Ok(ClaimVolumes::Ready { mounts, rebuild })
    }

    // Makes the missing volumes of a replica's claims on `worker`, in the
    // workload's project, owned by the replica. One for an ordinal that had
    // another before says so.
    pub fn create_replica_volumes(
        &mut self,
        workload: WorkloadId,
        template: &Template,
        ordinal: u16,
        worker: NodeId,
        now: UnixMillis,
    ) -> Result<()> {
        let workload = find(&self.connection, workload)?;
        self.in_scope(Scope::Project(workload.project), |store| {
            for (owner, claim) in template.claims(ordinal) {
                if claimed(&store.connection, workload.project, &owner)?.is_some() {
                    continue;
                }

                let spec = claim.volume(owner.volume_name()?, template.launch.runtime);
                let Owner { claim: name, .. } = owner.clone();
                let input = VolumeInput {
                    spec: Valid::create(spec)?,
                    backup: None,
                    backups: claim.backups.clone().map(Valid::create).transpose()?,
                    owner: Some(owner),
                };
                // The name is what makes this idempotent: a second try finds the
                // volume the first one made.
                store.create_volume_with(
                    RequestId::new(),
                    input,
                    worker,
                    now,
                    |connection, volume| {
                        let mut workload = find(connection, workload.id)?;
                        let had = workload
                            .claimed
                            .entry(name)
                            .or_default()
                            .entry(ordinal)
                            .or_default();
                        let replaced = *had;
                        *had += 1;
                        update_workload(connection, &workload, now)?;
                        if replaced == 0 {
                            return Ok(());
                        }

                        let volume = Volume {
                            replaced,
                            ..volume.clone()
                        };
                        update_volume(connection, &volume, now)
                    },
                )?;
            }
            Ok(())
        })
    }

    // The worker for a stateful replica's first start, before its claims
    // have volumes: the scheduler's choice for the replica, with room for its
    // volumes, spread from its siblings, and pinned to any named volume it
    // mounts.
    pub fn place_replica(
        &self,
        workload: WorkloadId,
        template: &Template,
        spec: &InstanceSpec,
        candidates: &[Candidate],
        now: UnixMillis,
    ) -> Result<NodeId> {
        let tx = self.connection.snapshot()?;
        let workload = find(&tx, workload)?;
        let candidates = policy::placement(&tx, workload.project, candidates, None)?;
        let mut siblings = BTreeMap::new();
        let mut seen = BTreeSet::new();
        for volume in owned(&tx, workload.project, &template.name)? {
            if let Some(owner) = &volume.owner
                && seen.insert(owner.ordinal)
            {
                *siblings.entry(volume.worker).or_insert(0) += 1;
            }
        }

        placement::select_with_volumes(
            &tx,
            workload.project,
            NewVolumes {
                size_mib: template.volumes.values().map(|claim| claim.size_mib).sum(),
                siblings: Some((workload.id, siblings)),
            },
            spec,
            candidates,
            now,
        )
    }

    // Removes the volumes a removed workload's replicas owned.
    pub(crate) fn remove_owned_volumes(
        &mut self,
        workload: WorkloadId,
        now: UnixMillis,
    ) -> Result<()> {
        let workload = find(&self.connection, workload)?;
        self.in_scope(Scope::Project(workload.project), |store| {
            for volume in owned(&store.connection, workload.project, &workload.name)? {
                let request = RequestId::derived(volume.request_id, "owner removal");
                store.remove_volume(volume.id, request, now)?;
            }
            Ok(())
        })
    }
}
