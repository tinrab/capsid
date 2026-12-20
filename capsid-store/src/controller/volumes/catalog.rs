use capsid_database::{Result, StoreError, records, target::Target};
use capsid_model::{
    AttemptId, BackupId, CheckpointId, InstanceId, InstanceSpec, Name, NodeId, ProjectId,
    RequestId, Runtime, Valid, VolumeId, VolumeMount, VolumeMountRequest,
    access::Principal,
    project::Usage,
    volume::{
        MAX_PROVISIONING_JOBS, Owner, Source, Spec, State, Volume,
        backup::{Backup, Policy},
        remote::CAPACITY,
    },
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, placement,
        projects::quota,
        volumes::{self, insert_volume, resolve_mounts, update_volume},
        workloads::claims,
    },
    named,
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

const VOLUME_NAME_TAKEN: &str =
    "SELECT EXISTS(SELECT 1 FROM volumes WHERE name = ?1 AND project = ?2)";

const LIST_VOLUMES: &str = concat!(
    "SELECT record FROM volumes
            WHERE name IS NOT NULL
                AND (",
    in_scope!("?1"),
    ")
            ORDER BY name"
);

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Receipt {
    Create {
        spec: Spec,
        volume: VolumeId,
        worker: NodeId,
    },
    Remove {
        volume: VolumeId,
        target: String,
    },
    Move {
        volume: VolumeId,
        target: String,
    },
    Backup {
        backup: BackupId,
        target: String,
    },
    RemoveBackup {
        backup: Box<Backup>,
        target: String,
    },
    Restore {
        volume: VolumeId,
        target: String,
    },
}

// A fork's copy of a volume is filled by its restore, not formatted.
const PROVISIONING: &str = "
    SELECT COUNT(*) FROM volumes
    WHERE state = 'creating' AND worker = ?1
        AND COALESCE(json_extract(record, '$.source.kind'), '') <> 'checkpoint'";

pub(crate) const RETAINED_ON_WORKER: &str = "SELECT COUNT(*) FROM volumes WHERE worker = ?1";

// The volume that an earlier `request` created. A request that names no
// worker matches whichever one it was placed on.
pub(crate) fn created(
    connection: &Connection,
    scope: Scope,
    request: RequestId,
    spec: &Spec,
    worker: Option<NodeId>,
) -> Result<Option<Volume>> {
    receipts::replay(
        connection,
        scope,
        RequestKind::Volume,
        request,
        |old: Receipt| match old {
            Receipt::Create {
                spec: old,
                volume,
                worker: original,
            } if old == *spec && worker.is_none_or(|worker| worker == original) => Some(volume),
            _ => None,
        },
    )?
    .map(|volume| volumes::find(connection, volume))
    .transpose()
}

// Checks room for a new volume and records it with its creation receipt.
pub(crate) fn insert_new(
    tx: &Connection,
    project: ProjectId,
    request: RequestId,
    spec: Spec,
    worker: NodeId,
    source: Option<Source>,
    created_by: Option<Principal>,
) -> Result<Volume> {
    if records::exists(tx, VOLUME_NAME_TAKEN, params![&spec.name, project])? {
        return Err(StoreError::conflict("volume name is already in use"));
    }

    records::ensure_capacity(tx, PROVISIONING, [worker], MAX_PROVISIONING_JOBS, || {
        StoreError::busy("volume provisioning capacity is busy")
    })?;
    placement::admit_node(tx, worker)?;
    records::ensure_capacity(tx, RETAINED_ON_WORKER, [worker], CAPACITY, || {
        StoreError::quota_exceeded(
            "worker volume catalogue is full, including retained removal records",
        )
    })?;

    let volume = Volume {
        created_by,
        project,
        worker,
        source,
        moving: None,
        move_error: None,
        owner: None,
        spare: false,
        backup: None,
        backups: None,
        id: VolumeId::new(),
        attempt: AttemptId::new(),
        request_id: request,
        spec,
        state: State::Creating,
    };
    insert_volume(tx, &volume)?;
    Ok(volume)
}

pub(crate) fn insert_created(tx: &Connection, volume: &Volume) -> Result<()> {
    receipts::insert(
        tx,
        Scope::Project(volume.project),
        RequestKind::Volume,
        volume.request_id,
        &Receipt::Create {
            spec: volume.spec.clone(),
            volume: volume.id,
            worker: volume.worker,
        },
    )
}

pub struct VolumeReferences {
    pub instances: Vec<InstanceId>,

    pub runs: Vec<RequestId>,
}

impl ControllerStore {
    pub fn find_volume(&self, target: impl Into<Target<VolumeId>>) -> Result<Volume> {
        named::find_named::<Volume>(&self.connection, self.scope, target)
    }

    pub fn list_volumes(&self) -> Result<Vec<Volume>> {
        records::list(&self.connection, LIST_VOLUMES, [self.scope.glob()])
    }

    pub fn replay_create_volume(
        &self,
        request: RequestId,
        spec: &Spec,
        worker: Option<NodeId>,
    ) -> Result<Option<Volume>> {
        created(&self.connection, self.scope, request, spec, worker)
    }

    pub fn create_volume(
        &mut self,
        request: RequestId,
        spec: Valid<Spec>,
        worker: NodeId,
    ) -> Result<Volume> {
        self.create_volume_with(request, spec, worker, None, None)
    }

    pub fn resolve_mounts(
        &self,
        runtime: Runtime,
        mounts: &[VolumeMountRequest],
    ) -> Result<Vec<VolumeMount>> {
        resolve_mounts(&self.connection, self.project(), runtime, mounts)
    }

    pub fn volume_references(&self, volume: VolumeId) -> Result<VolumeReferences> {
        let instances = self
            .list_instances()?
            .into_iter()
            .filter(|instance| {
                instance
                    .spec
                    .mounts
                    .iter()
                    .any(|mount| mount.volume == volume)
            })
            .map(|instance| instance.id)
            .collect();
        let runs = self
            .list_pending_runs()?
            .into_iter()
            .filter(|intent| intent.mounts.iter().any(|mount| mount.volume == volume))
            .map(|intent| intent.request_id)
            .collect();
        Ok(VolumeReferences { instances, runs })
    }

    pub fn replay_remove_volume(
        &self,
        target: impl Into<Target<VolumeId>>,
        request: RequestId,
    ) -> Result<Option<Volume>> {
        let target = target.into();
        receipts::replay(
            &self.connection,
            self.scope,
            RequestKind::Volume,
            request,
            |old: Receipt| match old {
                Receipt::Remove {
                    volume,
                    target: original,
                } if target.matches(&volume, &original) => Some(volume),
                _ => None,
            },
        )?
        .map(|volume| self.find_volume(volume))
        .transpose()
    }

    pub fn remove_volume(
        &mut self,
        target: impl Into<Target<VolumeId>>,
        request: RequestId,
    ) -> Result<Volume> {
        let target = target.into();
        if let Some(volume) = self.replay_remove_volume(&target, request)? {
            return Ok(volume);
        }

        let mut volume = self.find_volume(&target)?;
        if !self.list_volume_workspaces(volume.id)?.is_empty() {
            return Err(StoreError::busy("volume retains shared workspaces"));
        }

        if !self.list_volume_workloads(volume.id)?.is_empty() {
            return Err(StoreError::conflict(
                "volume is referenced by a declarative workload; remove that declaration first",
            ));
        }

        // A failed or lost volume may go, so that its replica gets a new one.
        if !matches!(volume.state, State::Failed { .. } | State::Lost)
            && claims::held(&self.connection, &volume)?
        {
            return Err(StoreError::conflict(
                "volume belongs to a replica of a stateful workload; scale it down or remove the workload first",
            ));
        }

        let references = self.volume_references(volume.id)?;
        if !references.instances.is_empty() || !references.runs.is_empty() {
            return Err(StoreError::conflict(
                "volume is referenced by a retained instance or pending run; remove those references first",
            ));
        }

        if volume.state != State::Removed {
            volume.state = State::Deleting;
        }

        let tx = self.connection.write()?;
        update_volume(&tx, &volume)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Volume,
            request,
            &Receipt::Remove {
                volume: volume.id,
                target: target.to_string(),
            },
        )?;
        tx.commit()?;
        Ok(volume)
    }

    pub fn observe_volume(&mut self, id: VolumeId, state: State) -> Result<bool> {
        let mut volume = self.find_volume(id)?;
        if !matches!(
            (&volume.state, &state),
            (State::Creating, State::Ready | State::Failed { .. })
                | (State::Deleting, State::Removed)
        ) {
            return Ok(false);
        }

        volume.state = state;
        let tx = self.connection.write()?;
        update_volume(&tx, &volume)?;
        tx.commit()?;
        Ok(true)
    }
}

// Gives a fork its own copy of each volume its checkpoint holds, on the
// fork's worker and named after the fork and the volume, or for a seeded
// replica, after the claim each mount is for; the fork's restore fills them. A
// name in use refuses the fork.
#[expect(clippy::too_many_arguments, reason = "one fork input each")]
pub(crate) fn create_fork_volumes(
    tx: &Connection,
    home: Option<ProjectId>,
    project: ProjectId,
    request: RequestId,
    checkpoint: CheckpointId,
    captured: Vec<Spec>,
    spec: &mut InstanceSpec,
    worker: NodeId,
    created_by: Option<&Principal>,
    claims: &[(Owner, Option<Policy>)],
) -> Result<()> {
    if captured.len() != spec.mounts.len() || !claims.is_empty() && claims.len() != captured.len() {
        return Err(StoreError::conflict(
            "a fork mounts other volumes than its checkpoint holds",
        ));
    }

    let fork = spec.name.clone();
    for (mount_index, (mount, mut volume)) in (0..).zip(spec.mounts.iter_mut().zip(captured)) {
        let claim = claims.get(usize::from(mount_index));
        volume.name = match claim {
            Some((owner, _)) => owner.volume_name()?,
            None => Name::create(format!("{fork}-{}", volume.name))?,
        };
        quota::admit(
            tx,
            home,
            project,
            &Usage {
                disk_mib: volume.size_mib,
                ..Usage::default()
            },
        )?;
        let mut created = insert_new(
            tx,
            project,
            RequestId::derived(request, &format!("volume/{mount_index}")),
            volume,
            worker,
            Some(Source::Checkpoint {
                id: checkpoint,
                mount: mount_index,
            }),
            created_by.cloned(),
        )?;
        insert_created(tx, &created)?;
        if let Some((owner, backups)) = claim {
            created.owner = Some(owner.clone());
            created.backups.clone_from(backups);
            update_volume(tx, &created)?;
        }

        mount.volume = created.id;
    }
    Ok(())
}
