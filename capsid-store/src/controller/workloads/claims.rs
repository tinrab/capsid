use std::collections::{BTreeMap, BTreeSet};

use capsid_database::{Result, StoreError, records};
use capsid_model::{
    InstanceSpec, NodeId, ProjectId, RequestId, Valid, VolumeMount, WorkloadId,
    volume::{Owner, State as VolumeState, Volume},
    workload::{State, Template, Workload},
};
use capsid_placement::Candidate;
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore,
        placement::{self, NewVolumes},
        projects::policy,
        workloads::find,
    },
    scope::Scope,
};

const BY_NAME: &str = "SELECT record FROM volumes WHERE name = ?1 AND project = ?2";

const WORKLOAD_BY_NAME: &str =
    "SELECT record FROM workload_records WHERE name = ?1 AND project = ?2";

const OWNED: &str = "
    SELECT record FROM volumes
    WHERE project = ?1 AND state <> 'removed'
        AND json_extract(record, '$.owner.workload') = ?2
    ORDER BY rowid";

// Where the volumes of one replica's claims stand.
#[derive(Debug)]
pub enum ClaimVolumes {
    // Every claim has a ready volume; these mount them.
    Ready(Vec<VolumeMount>),

    // A volume is not ready, or another owner holds its name.
    Waiting(String),

    // Some claims have no volume yet. A replica's volumes share a worker, so
    // the missing ones go beside `existing`, or, when there are none, where
    // the replica is placed.
    Missing { existing: Vec<Volume> },
}

// The volume with the name `owner` claims, whoever owns it.
fn claimed(connection: &Connection, project: ProjectId, owner: &Owner) -> Result<Option<Volume>> {
    records::get(
        connection,
        BY_NAME,
        params![owner.volume_name()?.as_str(), project],
    )
}

// Refuses a deploy or scale whose replicas would claim a volume name that
// another owner holds, since adopting it would hand its data to the workload,
// or whose own volume has another size, since volumes do not resize.
pub(crate) fn check_names(
    connection: &Connection,
    project: ProjectId,
    template: &Template,
    replicas: u16,
) -> Result<()> {
    for ordinal in 0..replicas {
        for (owner, claim) in template.claims(ordinal)? {
            let Some(volume) = claimed(connection, project, &owner)? else {
                continue;
            };
            let name = &volume.spec.name;
            if volume.owner.as_ref() != Some(&owner) {
                return Err(StoreError::conflict(format!(
                    "volume {name} exists and is not this workload's; remove or rename it"
                )));
            }

            if volume.spec.size_mib != claim.size_mib {
                return Err(StoreError::conflict(format!(
                    "volume {name} has {} MiB and the claim asks for {}; volumes do not resize",
                    volume.spec.size_mib, claim.size_mib
                )));
            }
        }
    }
    Ok(())
}

// The volumes a workload's replicas own, whether it still exists or not.
pub(crate) fn owned(
    connection: &Connection,
    project: ProjectId,
    workload: &str,
) -> Result<Vec<Volume>> {
    records::list(connection, OWNED, params![project, workload])
}

// Whether a replica of the active workload that owns `volume` still holds it.
pub(crate) fn held(connection: &Connection, volume: &Volume) -> Result<bool> {
    let Some(owner) = &volume.owner else {
        return Ok(false);
    };
    let found: Option<Workload> = records::get(
        connection,
        WORKLOAD_BY_NAME,
        params![owner.workload.as_str(), volume.project],
    )?;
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
        let mut existing = Vec::new();
        let mut missing = false;
        for (owner, claim) in template.claims(ordinal)? {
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
        Ok(ClaimVolumes::Ready(mounts))
    }

    // Makes the missing volumes of a replica's claims on `worker`, in the
    // workload's project, owned by the replica.
    pub fn create_replica_volumes(
        &mut self,
        workload: WorkloadId,
        template: &Template,
        ordinal: u16,
        worker: NodeId,
    ) -> Result<()> {
        let workload = find(&self.connection, workload)?;
        let scope = self.scope;
        self.set_scope(Scope::Project(workload.project));
        let created = self.create_claims(&workload, template, ordinal, worker);
        self.set_scope(scope);
        created
    }

    fn create_claims(
        &mut self,
        workload: &Workload,
        template: &Template,
        ordinal: u16,
        worker: NodeId,
    ) -> Result<()> {
        for (owner, claim) in template.claims(ordinal)? {
            if claimed(&self.connection, workload.project, &owner)?.is_some() {
                continue;
            }

            let spec = claim.volume(owner.volume_name()?, template.launch.runtime);
            let backups = claim.backups.clone().map(Valid::create).transpose()?;
            // The name is what makes this idempotent: a second try finds the
            // volume the first one made.
            self.create_owned_volume(
                RequestId::new(),
                Valid::create(spec)?,
                worker,
                None,
                backups,
                Some(owner),
            )?;
        }
        Ok(())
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
        )
    }

    // Removes the volumes a removed workload's replicas owned.
    pub fn remove_owned_volumes(&mut self, workload: WorkloadId) -> Result<()> {
        let workload = find(&self.connection, workload)?;
        let scope = self.scope;
        self.set_scope(Scope::Project(workload.project));
        let removed = self.remove_claims(&workload);
        self.set_scope(scope);
        removed
    }

    fn remove_claims(&mut self, workload: &Workload) -> Result<()> {
        for volume in owned(&self.connection, workload.project, &workload.name)? {
            let request = RequestId::derived(volume.request_id, "owner removal");
            self.remove_volume(volume.id, request)?;
        }
        Ok(())
    }
}
