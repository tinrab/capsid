use capsid_database::{Result, StoreError, records, target::Target};
use capsid_model::{
    AttemptId, BackupId, CheckpointId, InstanceSpec, Name, NodeId, ProjectId, RequestId, Runtime,
    Valid, VolumeId, VolumeMount, VolumeMountRequest,
    access::Principal,
    project::{Limit, Usage},
    relocation::MoveRequest,
    time::UnixMillis,
    volume::{
        GrowRequest, MAX_PROVISIONING_JOBS, Owner, Source, Spec, State, Volume,
        backup::{self, Backup, Policy},
        remote::CAPACITY,
    },
};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, placement,
        projects::quota,
        volumes::{
            self, backups, insert_volume, references::references, resolve_mounts, update_volume,
        },
        workloads::claims,
    },
    named,
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

const LIST_VOLUMES: &str = concat!(
    "SELECT record FROM volumes WHERE name IS NOT NULL AND (",
    in_scope!("?1"),
    ") ORDER BY name"
);

// A fork's copy of a volume is filled by its restore, not formatted.
const COUNT_PROVISIONING: &str = "
    SELECT COUNT(*) FROM volumes
    WHERE state = 'creating' AND node = ?1
        AND COALESCE(json_extract(record, '$.source.kind'), '') <> 'checkpoint'";

const COUNT_ON_WORKER: &str = "SELECT COUNT(*) FROM volumes WHERE node = ?1";

// Every request that changes volumes or backups, with what it did.
#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Receipt {
    Create {
        input: Box<Recorded>,
        worker: NodeId,
        volume: VolumeId,
    },
    Remove {
        target: String,
        volume: VolumeId,
    },
    Grow {
        target: String,
        request: GrowRequest,
        volume: VolumeId,
    },
    Move {
        target: String,
        request: MoveRequest,
        volume: VolumeId,
        // The allocation that takes its place.
        new: VolumeId,
    },
    Backup {
        target: String,
        request: backup::CreateRequest,
        volume: VolumeId,
        backup: BackupId,
    },
    RemoveBackup {
        target: String,
        backup: Box<Backup>,
    },
    Restore {
        target: String,
        request: backup::RestoreRequest,
        volume: VolumeId,
        // The allocation that takes its place.
        new: VolumeId,
    },
}

// A volume input as its receipt keeps it.
#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Recorded {
    spec: Spec,

    backup: Option<BackupId>,

    backups: Option<Policy>,

    owner: Option<Owner>,
}

// What a new volume is made from.
#[derive(Debug, Clone)]
pub struct VolumeInput {
    pub spec: Valid<Spec>,

    // Fills it; `spec` has the backup's size, filesystem, and runtime.
    pub backup: Option<BackupId>,

    pub backups: Option<Valid<Policy>>,

    // The replica whose claim it is for.
    pub owner: Option<Owner>,
}

impl VolumeInput {
    fn recorded(&self) -> Recorded {
        Recorded {
            spec: (*self.spec).clone(),
            backup: self.backup,
            backups: self.backups.as_deref().cloned(),
            owner: self.owner.clone(),
        }
    }
}

impl From<Valid<Spec>> for VolumeInput {
    fn from(spec: Valid<Spec>) -> Self {
        Self {
            spec,
            backup: None,
            backups: None,
            owner: None,
        }
    }
}

// The claim of a seeded replica that a fork's volume is for.
#[derive(Debug, Clone)]
pub struct ClaimedVolume {
    pub owner: Owner,

    pub size_mib: u64,

    pub backups: Option<Policy>,
}

// An allocation to record on a worker.
pub(crate) struct NewVolume {
    pub(crate) id: VolumeId,

    pub(crate) project: ProjectId,

    pub(crate) request: RequestId,

    pub(crate) spec: Spec,

    pub(crate) worker: NodeId,

    pub(crate) source: Option<Source>,

    pub(crate) backups: Option<Policy>,

    pub(crate) owner: Option<Owner>,

    pub(crate) spare: bool,

    pub(crate) created_by: Option<Principal>,
}

impl NewVolume {
    // The allocation on `worker` that takes the place of `old`.
    pub(crate) fn replacing(
        old: &Volume,
        request: RequestId,
        worker: NodeId,
        source: Source,
    ) -> Self {
        Self {
            id: VolumeId::new(),
            project: old.project,
            request,
            spec: old.spec.clone(),
            worker,
            source: Some(source),
            backups: old.backups.clone(),
            owner: old.owner.clone(),
            spare: false,
            created_by: old.created_by.clone(),
        }
    }
}

pub(crate) fn in_scope(connection: &Connection, scope: Scope) -> Result<Vec<Volume>> {
    records::list(connection, LIST_VOLUMES, [scope.glob()])
}

// Records an allocation on a worker that takes new ones.
pub(crate) fn insert_new(
    connection: &Connection,
    new: NewVolume,
    now: UnixMillis,
) -> Result<Volume> {
    placement::admit_node(connection, new.worker)?;
    records::ensure_capacity(connection, COUNT_ON_WORKER, [new.worker], CAPACITY, || {
        StoreError::quota_exceeded(
            "worker volume catalogue is full, including retained removal records",
        )
    })?;
    let volume = Volume {
        created_by: new.created_by,
        project: new.project,
        worker: new.worker,
        source: new.source,
        moving: None,
        move_error: None,
        owner: new.owner,
        spare: new.spare,
        replaced: false,
        backup: None,
        backups: new.backups,
        id: new.id,
        attempt: AttemptId::new(),
        request_id: new.request,
        spec: new.spec,
        growing: None,
        nearly_full: false,
        state: State::Creating,
    };
    insert_volume(connection, &volume, now)?;
    Ok(volume)
}

// Records an allocation under a free name that its worker formats, or fills
// from a backup.
pub(crate) fn provision(
    connection: &Connection,
    new: NewVolume,
    now: UnixMillis,
) -> Result<Volume> {
    named::ensure_free::<Volume>(connection, new.project, new.spec.name.as_str())?;
    records::ensure_capacity(
        connection,
        COUNT_PROVISIONING,
        [new.worker],
        MAX_PROVISIONING_JOBS,
        || StoreError::busy("volume provisioning capacity is busy"),
    )?;
    insert_new(connection, new, now)
}

pub(crate) fn admit_size(
    connection: &Connection,
    home: Option<ProjectId>,
    project: ProjectId,
    size_mib: u64,
) -> Result<()> {
    let usage = Usage::from([(Limit::DiskMib, size_mib)]);
    quota::admit(connection, home, project, &usage)
}

// The volume that an earlier request made or changed, if its receipt is for
// what `select` looks for.
pub(crate) fn replayed(
    connection: &Connection,
    scope: Scope,
    request: RequestId,
    select: impl FnOnce(Receipt) -> Option<VolumeId>,
) -> Result<Option<Volume>> {
    receipts::replay(connection, scope, RequestKind::Volume, request, select)?
        .map(|volume| volumes::find(connection, volume))
        .transpose()
}

// The volume that an earlier `request` created. A request that names no
// worker matches whichever one it was placed on.
fn created(
    connection: &Connection,
    scope: Scope,
    request: RequestId,
    input: &VolumeInput,
    worker: Option<NodeId>,
) -> Result<Option<Volume>> {
    replayed(connection, scope, request, |old| match old {
        Receipt::Create {
            input: old,
            worker: original,
            volume,
        } => (*old == input.recorded() && worker.is_none_or(|worker| worker == original))
            .then_some(volume),
        _ => None,
    })
}

fn removed(
    connection: &Connection,
    scope: Scope,
    target: &Target<VolumeId>,
    request: RequestId,
) -> Result<Option<Volume>> {
    replayed(connection, scope, request, |old| match old {
        Receipt::Remove {
            target: original,
            volume,
        } => target.matches(&volume, &original).then_some(volume),
        _ => None,
    })
}

impl ControllerStore {
    pub fn find_volume(&self, target: impl Into<Target<VolumeId>>) -> Result<Volume> {
        named::find_named::<Volume>(&self.connection, self.scope, target)
    }

    pub fn list_volumes(&self) -> Result<Vec<Volume>> {
        in_scope(&self.connection, self.scope)
    }

    // What an earlier `request` for this input made, for a caller that would
    // choose a worker for it otherwise.
    pub fn replay_create_volume(
        &self,
        request: RequestId,
        input: &VolumeInput,
        worker: Option<NodeId>,
    ) -> Result<Option<Volume>> {
        created(&self.connection, self.scope, request, input, worker)
    }

    pub fn create_volume(
        &mut self,
        request: RequestId,
        input: impl Into<VolumeInput>,
        worker: NodeId,
        now: UnixMillis,
    ) -> Result<Volume> {
        self.create_volume_with(request, input, worker, now, |_, _| Ok(()))
    }

    // The same, with what `keep` records of it.
    pub(crate) fn create_volume_with(
        &mut self,
        request: RequestId,
        input: impl Into<VolumeInput>,
        worker: NodeId,
        now: UnixMillis,
        keep: impl FnOnce(&Connection, &Volume) -> Result<()>,
    ) -> Result<Volume> {
        let project = self.project();
        let input = input.into();
        let tx = self.connection.write()?;
        if let Some(volume) = created(&tx, self.scope, request, &input, Some(worker))? {
            return Ok(volume);
        }

        if input.backups.is_some() {
            backups::ensure_covered(input.spec.runtime)?;
        }

        let source = match input.backup {
            Some(backup) => Some(backups::source_of(&backups::find_ready(
                &tx, self.scope, backup,
            )?)?),
            None => None,
        };

        admit_size(&tx, self.home, project, input.spec.size_mib)?;
        let recorded = input.recorded();
        let volume = provision(
            &tx,
            NewVolume {
                id: VolumeId::new(),
                project,
                request,
                spec: input.spec.into_inner(),
                worker,
                source,
                backups: input.backups.map(Valid::into_inner),
                owner: input.owner,
                spare: false,
                created_by: self.actor.clone(),
            },
            now,
        )?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Volume,
            request,
            &Receipt::Create {
                input: Box::new(recorded),
                worker,
                volume: volume.id,
            },
            now,
        )?;
        keep(&tx, &volume)?;
        tx.commit()?;
        Ok(volume)
    }

    pub fn resolve_mounts(
        &self,
        runtime: Runtime,
        mounts: &[VolumeMountRequest],
    ) -> Result<Vec<VolumeMount>> {
        resolve_mounts(&self.connection, self.project(), runtime, mounts)
    }

    pub fn remove_volume(
        &mut self,
        target: impl Into<Target<VolumeId>>,
        request: RequestId,
        now: UnixMillis,
    ) -> Result<Volume> {
        let target = target.into();
        let tx = self.connection.write()?;
        if let Some(volume) = removed(&tx, self.scope, &target, request)? {
            return Ok(volume);
        }

        let mut volume = named::find_named::<Volume>(&tx, self.scope, &target)?;
        let references = references(&tx, volume.id)?;
        if !references.workspaces.is_empty() {
            return Err(StoreError::busy("volume retains shared workspaces"));
        }

        if !references.workloads.is_empty() {
            return Err(StoreError::conflict(
                "volume is referenced by a declarative workload; remove that declaration first",
            ));
        }

        // A failed or lost volume may go, so that its replica gets a new one.
        if !matches!(volume.state, State::Failed { .. } | State::Lost)
            && claims::held(&tx, &volume)?
        {
            return Err(StoreError::conflict(
                "volume belongs to a replica of a stateful workload; scale it down or remove the workload first",
            ));
        }

        if !references.instances.is_empty() || !references.runs.is_empty() {
            return Err(StoreError::conflict(
                "volume is referenced by a retained instance or pending run; remove those references first",
            ));
        }

        if volume.state != State::Removed {
            volume.state = State::Deleting;
        }

        backups::abandon(&tx, &mut volume, backups::VOLUME_GONE, now)?;
        update_volume(&tx, &volume, now)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Volume,
            request,
            &Receipt::Remove {
                target: target.to_string(),
                volume: volume.id,
            },
            now,
        )?;
        tx.commit()?;
        Ok(volume)
    }

    // Records what a worker reports of the state of an allocation, and answers
    // whether that is news.
    pub fn observe_volume(&mut self, id: VolumeId, state: State, now: UnixMillis) -> Result<bool> {
        let mut volume = volumes::find(&self.connection, id)?;
        if !matches!(
            (&volume.state, &state),
            (State::Creating, State::Ready | State::Failed { .. })
                | (State::Deleting, State::Removed)
        ) {
            return Ok(false);
        }

        volume.state = state;
        let tx = self.connection.write()?;
        update_volume(&tx, &volume, now)?;
        tx.commit()?;
        Ok(true)
    }
}

// A fork whose checkpoint holds volumes.
pub(crate) struct Fork<'a> {
    pub(crate) home: Option<ProjectId>,

    pub(crate) project: ProjectId,

    pub(crate) request: RequestId,

    pub(crate) checkpoint: CheckpointId,

    // What the checkpoint holds, in the order of the fork's mounts.
    pub(crate) captured: Vec<Spec>,

    // The claims a seeded replica's volumes are for, in the same order.
    pub(crate) claims: Vec<ClaimedVolume>,

    pub(crate) worker: NodeId,

    pub(crate) created_by: Option<&'a Principal>,
}

// Gives a fork its own copy of each volume its checkpoint holds, on the
// fork's worker and named after the fork and the volume, or for a seeded
// replica, after the claim each mount is for; the fork's restore fills them. A
// name in use refuses the fork.
pub(crate) fn create_fork_volumes(
    connection: &Connection,
    fork: Fork<'_>,
    spec: &mut InstanceSpec,
    now: UnixMillis,
) -> Result<()> {
    let count = fork.captured.len();
    if count != spec.mounts.len() || !fork.claims.is_empty() && fork.claims.len() != count {
        return Err(StoreError::conflict(
            "a fork mounts other volumes than its checkpoint holds",
        ));
    }

    let mut claims = fork.claims.into_iter();
    for (index, (mount, mut volume)) in (0..).zip(spec.mounts.iter_mut().zip(fork.captured)) {
        let claim = claims.next();
        volume.name = match &claim {
            Some(claim) => {
                volume.size_mib = volume.size_mib.max(claim.size_mib);
                claim.owner.volume_name()?
            }
            None => Name::create(format!("{}-{}", spec.name, volume.name))?,
        };
        admit_size(connection, fork.home, fork.project, volume.size_mib)?;
        let (owner, backups) = match claim {
            Some(claim) => (Some(claim.owner), claim.backups),
            None => (None, None),
        };
        named::ensure_free::<Volume>(connection, fork.project, volume.name.as_str())?;
        let created = insert_new(
            connection,
            NewVolume {
                id: VolumeId::new(),
                project: fork.project,
                request: RequestId::derived(fork.request, &format!("volume/{index}")),
                spec: volume,
                worker: fork.worker,
                source: Some(Source::Checkpoint {
                    id: fork.checkpoint,
                    mount: index,
                }),
                backups,
                owner,
                spare: false,
                created_by: fork.created_by.cloned(),
            },
            now,
        )?;
        mount.volume = created.id;
    }
    Ok(())
}
