pub(crate) mod keys;

use std::collections::{BTreeMap, BTreeSet};

use capsid_database::{
    Resource, Result, StoreError,
    records::{self, Page},
    target::Target,
};
use capsid_model::{
    AttemptId, CheckpointId, DesiredState, Instance, InstanceId, NAME, NodeId, ObservedState,
    OperationKind, OperationState, ProjectId, RequestId, SecretId,
    access::Principal,
    checkpoint::{
        Checkpoint, CheckpointRoute, Copied, CreateRequest, Export, Fill, PageCache, Purpose,
        ReplicaOf, RestoreSource, State,
    },
    dataset,
    event::{Detail, Kind as EventKind},
    restart::{Origin, Phase},
    time::UnixMillis,
    volume,
    workload::{self, Template, Workload},
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore,
        dispatch::terminated,
        events, failure,
        instances::{
            self, find_operation_for_request, request_in_transaction, update_instance,
            update_operation,
        },
        projects::{path_to, quota},
        relocations, saves, secrets,
        sleep::standby,
        volumes::{self, keys as volume_keys},
        workloads, workspaces,
    },
    named,
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Receipt {
    Create {
        selector: String,
        checkpoint: CheckpointId,
        name: Option<String>,
        keep_running: bool,
        page_cache: Option<PageCache>,
    },
    Restore {
        selector: String,
        checkpoint: CheckpointId,
    },
    Remove {
        selector: String,
        checkpoint: CheckpointId,
    },
}

const LIST_ALL_CHECKPOINTS: &str = "SELECT record FROM checkpoints ORDER BY rowid";

const LIST_WORKER_WORK: &str = "
    SELECT record FROM checkpoints
    WHERE instance = ?1 AND json_extract(record, '$.holder') = ?2 AND (
        state IN ('creating', 'sealing', 'deleting')
        OR (state IN ('ready', 'restoring') AND json_extract(record, '$.export') = 'requested')
    )
    ORDER BY rowid";

const CHECKPOINT_EXISTS_ON_WORKER: &str = "
    SELECT EXISTS(
        SELECT 1 FROM checkpoints
        WHERE instance = ?1 AND json_extract(record, '$.holder') = ?2 AND state <> 'deleted'
    )";

// A failed checkpoint and one being deleted can't be restored into their
// instance, and a replica's never is; the reaper keeps the instance's row while
// a checkpoint names it.
const PINS_INSTANCE: &str = "
    SELECT EXISTS(
        SELECT 1 FROM checkpoints
        WHERE instance = ?1 AND state NOT IN ('failed', 'deleting', 'deleted')
            AND json_extract(record, '$.replica') IS NULL
    )";

const LIST_LEFT_OF_INSTANCE: &str = "
    SELECT record FROM checkpoints WHERE instance = ?1 AND state <> 'deleted' ORDER BY rowid";

// A save gives way to any operation.
const OPERATION_BUSY: &str = "
    SELECT EXISTS(
        SELECT 1 FROM checkpoints
        WHERE instance = ?1 AND (
            state = 'restoring'
            OR (
                state IN ('creating', 'sealing', 'captured')
                AND COALESCE(json_extract(record, '$.purpose'), 'kept') <> 'save'
            )
        )
    )";

const INSERT_CHECKPOINT: &str = "
    INSERT INTO checkpoints (id, name, instance, state, record, project)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6)";

const LIST_SHARED_WITH_SECRET: &str = "
    SELECT record FROM checkpoints
    WHERE state NOT IN ('failed', 'deleted') AND json_extract(record, '$.shared')
        AND EXISTS(SELECT 1 FROM json_each(record, '$.secrets') WHERE value = ?1)
    ORDER BY rowid";

const LIST_CHECKPOINTS_OF_INSTANCE: &str =
    "SELECT record FROM checkpoints WHERE instance = ?1 ORDER BY rowid";

const OPERATION_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM operations WHERE request = ?1)";

const UPDATE_CHECKPOINT: &str = "
    UPDATE checkpoints SET name = ?2, state = ?3, record = ?4 WHERE id = ?1";

const LIST_SETTLING: &str = "
    SELECT record FROM checkpoints WHERE state IN ('captured', 'restoring') ORDER BY rowid";

const LIST_CHECKPOINTS: &str = concat!(
    "
    SELECT record FROM checkpoints
    WHERE ",
    in_scope!("?1"),
    "
    ORDER BY rowid"
);

// A person sees neither the saves, which Capsid replaces, nor the checkpoints
// that are gone.
const PAGE_CHECKPOINTS: &str = concat!(
    "
    SELECT id, record FROM checkpoints
    WHERE state <> 'deleted'
        AND COALESCE(json_extract(record, '$.purpose'), 'kept') <> 'save'
        AND (?2 IS NULL OR id > ?2)
        AND (",
    in_scope!("?1"),
    ")
    ORDER BY id"
);

named::named!(Checkpoint {
    id: CheckpointId,
    resource: Checkpoint,
    table: "checkpoints"
});

impl events::Evented for Checkpoint {
    const KIND: EventKind = EventKind::Checkpoint;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.id.to_string()
    }

    fn name(&self) -> Option<String> {
        self.name.clone()
    }

    fn state(&self) -> String {
        match self.state {
            State::Deleted => events::REMOVED.to_owned(),
            _ => self.state.kind().to_string(),
        }
    }

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        let reason = |record: &Self| match &record.state {
            State::Failed { error, .. } => Some(error.clone()),
            _ => record.last_error.clone(),
        };
        events::new_reason(before.and_then(reason).as_ref(), reason(after).as_ref())
            .into_iter()
            .collect()
    }
}

pub(crate) fn find(connection: &Connection, id: CheckpointId) -> Result<Checkpoint> {
    named::find_id::<Checkpoint>(connection, &id)
}

// The event of a checkpoint that an operator took. Capsid's own come and go with
// every save and sleep, which the events of their sandbox tell.
fn record_event(
    connection: &Connection,
    before: Option<&Checkpoint>,
    after: &Checkpoint,
    now: UnixMillis,
) -> Result<()> {
    if after.purpose == Purpose::Kept {
        events::record(connection, before, after, now)?;
    }
    Ok(())
}

fn update_checkpoint(connection: &Connection, record: &Checkpoint) -> Result<()> {
    let name = if matches!(record.state, State::Deleted) {
        None
    } else {
        record.name.as_deref()
    };
    records::update(
        connection,
        UPDATE_CHECKPOINT,
        params![
            record.id,
            name,
            record.state.kind().as_str(),
            records::encode(record)?
        ],
        Resource::Checkpoint,
        record.id,
    )
}

fn fail_operation(connection: &Connection, request: RequestId, reason: String) -> Result<()> {
    let mut operation = find_operation_for_request(connection, request)?;
    operation.state = OperationState::Failed {
        category: None,
        reason,
    };
    update_operation(connection, &operation)
}

fn validate_name(name: Option<&str>) -> Result<()> {
    if let Some(name) = name {
        NAME.validate(name)?;
    }
    Ok(())
}

// The checkpoint a template's seed names, which its new replicas fork: a ready
// one that an operator took, with a volume at the path and of the size of each of
// the template's claims, and no other.
pub(crate) fn seed(
    connection: &Connection,
    project: ProjectId,
    template: &Template,
) -> Result<Option<CheckpointId>> {
    let Some(target) = &template.seed else {
        return Ok(None);
    };
    let record = find_forkable(connection, Scope::Project(project), target.as_str())?;
    let Some(manifest) = record
        .manifest
        .as_ref()
        .filter(|_| matches!(record.state, State::Ready) && record.purpose == Purpose::Kept)
    else {
        return Err(StoreError::conflict(
            "a seed must be a ready checkpoint that an operator took",
        ));
    };
    let claimed = manifest.spec.mounts.len() == template.volumes.len()
        && manifest
            .spec
            .mounts
            .iter()
            .zip(&record.volumes)
            .all(|(mount, volume)| {
                template
                    .volumes
                    .values()
                    .any(|claim| claim.path == mount.target && claim.size_mib >= volume.size_mib)
            });
    if !claimed {
        return Err(StoreError::conflict(
            "the seed's volumes must be the workload's claims, at the same paths and no larger",
        ));
    }
    Ok(Some(record.id))
}

// A running standalone sandbox without shared state other than volumes and
// the datasets it reads.
pub(crate) fn check_standalone(connection: &Connection, instance: &Instance) -> Result<()> {
    check_standalone_shape(connection, instance)?;
    check_running(instance)
}

fn check_running(instance: &Instance) -> Result<()> {
    if instance.desired != DesiredState::Running
        || !matches!(instance.observed, ObservedState::Running { .. })
    {
        return Err(StoreError::conflict(
            "checkpoint requires a running instance",
        ));
    }
    Ok(())
}

// A standalone sandbox in any state whose memory can be saved: no owner or
// shared workspaces.
pub(crate) fn check_standalone_shape(connection: &Connection, instance: &Instance) -> Result<()> {
    check_saves(instance)?;
    if workloads::get_owner(connection, instance.id)?.is_some()
        || instance.job_group.is_some()
        || instance.publisher.is_some()
    {
        return Err(StoreError::conflict(
            "checkpoints require a standalone instance",
        ));
    }

    check_capturable(connection, instance)
}

fn check_saves(instance: &Instance) -> Result<()> {
    let spec = &instance.spec;
    if !spec.runtime.saves() {
        return Err(StoreError::conflict(format!(
            "the {} runtime can't save a sandbox's memory, which checkpoints and moves take; firecracker and gvisor can",
            spec.runtime
        )));
    }

    if spec.resources.gpu.is_some() {
        return Err(StoreError::conflict(
            "a checkpoint can't hold what a sandbox has on its GPU",
        ));
    }
    Ok(())
}

// What any capture needs of an instance, standalone or a replica.
fn check_capturable(connection: &Connection, instance: &Instance) -> Result<()> {
    if instance.spec.auto_remove {
        return Err(StoreError::conflict(
            "automatic-removal instances cannot retain checkpoints",
        ));
    }

    if workspaces::protects_instance(connection, instance.id)? {
        return Err(StoreError::conflict(
            "checkpoint requires shared workspace attachments and their cleanup to be released",
        ));
    }

    if !instance.spec.workspaces.is_empty() || !instance.startup_workspaces.is_empty() {
        return Err(StoreError::conflict(
            "checkpoints with shared workspaces are not supported",
        ));
    }

    // Two copies of the sandbox would each publish the version it writes.
    if instance.spec.datasets.iter().any(dataset::Mount::writes) {
        return Err(StoreError::conflict(
            "checkpoints of a sandbox that writes a new dataset version are not supported",
        ));
    }
    Ok(())
}

// The checkpoint that the request took already.
fn replayed_creation(
    connection: &Connection,
    scope: Scope,
    request: &CreateRequest,
) -> Result<Option<Checkpoint>> {
    receipts::replay(
        connection,
        scope,
        RequestKind::Checkpoint,
        request.request_id,
        |old: Receipt| match old {
            Receipt::Create {
                selector,
                checkpoint,
                name,
                keep_running,
                page_cache,
            } if selector == request.instance
                && name == request.name
                && keep_running == request.keep_running
                && page_cache == request.page_cache =>
            {
                Some(checkpoint)
            }
            _ => None,
        },
    )?
    .map(|id| find(connection, id))
    .transpose()
}

#[derive(Clone, Copy)]
enum Mutation {
    Restore,
    Remove,
}

// The checkpoint that the request restored or removed already.
fn replayed(
    connection: &Connection,
    scope: Scope,
    target: &Target<CheckpointId>,
    request: RequestId,
    mutation: Mutation,
) -> Result<Option<Checkpoint>> {
    receipts::replay(
        connection,
        scope,
        RequestKind::Checkpoint,
        request,
        |old: Receipt| match (mutation, old) {
            (
                Mutation::Restore,
                Receipt::Restore {
                    checkpoint,
                    selector,
                },
            )
            | (
                Mutation::Remove,
                Receipt::Remove {
                    checkpoint,
                    selector,
                },
            ) if target.matches(&checkpoint, &selector) => Some(checkpoint),
            _ => None,
        },
    )?
    .map(|id| find(connection, id))
    .transpose()
}

// A checkpoint that a request may restore or remove.
fn find_mutable(
    connection: &Connection,
    scope: Scope,
    target: &Target<CheckpointId>,
) -> Result<Checkpoint> {
    let record: Checkpoint = named::find_named(connection, scope, target)?;
    if record.purpose == Purpose::Save {
        return Err(StoreError::conflict(
            "the checkpoint is a save, which only Capsid replaces and removes",
        ));
    }
    Ok(record)
}

// The specs of the volumes a fork of `checkpoint` gets copies of.
pub(crate) fn captured_volumes(
    connection: &Connection,
    checkpoint: CheckpointId,
) -> Result<Vec<volume::Spec>> {
    let record = find(connection, checkpoint)?;
    check_kept(&record)?;
    Ok(record.volumes)
}

// Records the first attempt of a fork as a restore of the checkpoint, in the
// transaction that creates the forked instance. A fork placed on another worker
// reads the checkpoint from its holder, once it is sealed.
pub(crate) fn admit_fork(
    connection: &Connection,
    checkpoint: CheckpointId,
    fork: &Instance,
) -> Result<()> {
    let mut record = find(connection, checkpoint)?;
    check_forkable(&record, fork.worker)?;
    check_kept(&record)?;

    if !forkable_from(connection, &record, fork.project)? {
        return Err(StoreError::missing(
            Resource::Checkpoint,
            record.id.to_string(),
        ));
    }

    record.restores.push(fork.attempt);
    update_checkpoint(connection, &record)
}

fn check_forkable(record: &Checkpoint, worker: NodeId) -> Result<()> {
    match record.state {
        State::Ready => Ok(()),
        State::Sealing if worker == record.holder => Ok(()),
        State::Sealing => Err(StoreError::busy(
            "the checkpoint forks only on the worker that holds it until it is ready",
        )),
        _ => Err(StoreError::conflict("checkpoint is not ready to fork")),
    }
}

fn check_kept(record: &Checkpoint) -> Result<()> {
    if record.purpose != Purpose::Kept {
        return Err(StoreError::conflict(
            "Capsid took this checkpoint for its sandbox, and only that sandbox resumes from it",
        ));
    }
    Ok(())
}

// The checkpoints that projects below may fork and that may hold the secret.
pub(crate) fn shared_with_secret(
    connection: &Connection,
    secret: SecretId,
) -> Result<Vec<Checkpoint>> {
    records::list(connection, LIST_SHARED_WITH_SECRET, [secret])
}

// Whether `project` may fork the checkpoint: it is the checkpoint's own, or
// below a project that shares it.
fn forkable_from(connection: &Connection, record: &Checkpoint, project: ProjectId) -> Result<bool> {
    Ok(record.project == project
        || record.shared
            && path_to(connection, project)?
                .iter()
                .any(|level| level.id == record.project))
}

// A checkpoint of the project, or the nearest one that a project above shares
// with it.
fn find_forkable(
    connection: &Connection,
    scope: Scope,
    target: impl Into<Target<CheckpointId>>,
) -> Result<Checkpoint> {
    let target = target.into();
    if let Some(record) = named::get_named(connection, scope, &target)? {
        return Ok(record);
    }

    if let Some(project) = scope.project() {
        for above in path_to(connection, project)?.iter().rev() {
            let found: Option<Checkpoint> =
                named::get_named(connection, Scope::Project(above.id), &target)?;
            if let Some(record) = found.filter(|record| record.shared) {
                return Ok(record);
            }
        }
    }
    Err(StoreError::missing(
        Resource::Checkpoint,
        target.to_string(),
    ))
}

fn request_export(record: &mut Checkpoint) -> Result<()> {
    if !matches!(record.state, State::Ready | State::Restoring { .. }) {
        return Err(StoreError::conflict("checkpoint is not ready to export"));
    }

    record.export = Some(Export::Requested);
    Ok(())
}

pub(crate) fn restore_source(
    connection: &Connection,
    instance: InstanceId,
    attempt: AttemptId,
) -> Result<Option<RestoreSource>> {
    let all: Vec<Checkpoint> = records::list(connection, LIST_ALL_CHECKPOINTS, [])?;
    let Some(record) = all
        .into_iter()
        .find(|record| record.restores.contains(&attempt))
    else {
        return Ok(None);
    };
    let fork = record.instance != instance;
    let fills = if fork {
        fills(connection, &record, instance)?.ok_or_else(|| {
            StoreError::conflict("a fork mounts a volume its checkpoint does not fill")
        })?
    } else if record.filled_by == Some(attempt) {
        match fills(connection, &record, instance)? {
            Some(fills) => fills,
            None => return Ok(None),
        }
    } else {
        Vec::new()
    };
    Ok(Some(RestoreSource {
        fork,
        checkpoint: record.id,
        source_attempt: record.source_attempt,
        fills,
    }))
}

// The volumes that a fork, or a sandbox that went to another worker, mounts in
// place of its checkpoint's, which the restore fills, or nothing if it mounts
// others. A sandbox that has moved again since mounts copies of them, and that
// restore lies behind it.
fn fills(
    connection: &Connection,
    record: &Checkpoint,
    instance: InstanceId,
) -> Result<Option<Vec<Fill>>> {
    let mounts = instances::find(connection, instance)?.spec.mounts;
    let mut fills = Vec::with_capacity(mounts.len());
    for mount in &mounts {
        let volume = volumes::find(connection, mount.volume)?;
        if !matches!(volume.source, Some(volume::Source::Checkpoint { id, .. }) if id == record.id)
        {
            return Ok(None);
        }

        fills.push(Fill {
            volume: volume.id,
            attempt: volume.attempt,
            size_mib: volume.spec.size_mib,
        });
    }
    Ok(Some(fills))
}

// The work a worker does for the checkpoints it holds of an instance: capture
// while creating, delete the files while deleting.
pub(crate) fn worker_work(
    connection: &Connection,
    instance: InstanceId,
    holder: NodeId,
) -> Result<Vec<Checkpoint>> {
    let records: Vec<Checkpoint> =
        records::list(connection, LIST_WORKER_WORK, params![instance, holder])?;
    Ok(records.into_iter().map(bare).collect())
}

// A checkpoint as its holder gets it, which needs only the identity and the
// state.
pub(crate) fn bare(mut record: Checkpoint) -> Checkpoint {
    record.last_error = None;
    record.manifest = None;
    record.restores.clear();
    record.copy = None;
    record
}

// Whether a worker has files of any checkpoint of the instance.
pub(crate) fn held(connection: &Connection, instance: InstanceId, holder: NodeId) -> Result<bool> {
    records::exists(
        connection,
        CHECKPOINT_EXISTS_ON_WORKER,
        params![instance, holder],
    )
}

// Applies a worker's progress on that work to the accepted records.
pub(crate) fn observe_worker(
    connection: &Connection,
    instance: InstanceId,
    reported: &[Checkpoint],
    now: UnixMillis,
) -> Result<()> {
    for report in reported {
        let mut record = find(connection, report.id)?;
        if record.instance != instance || record.source_attempt != report.source_attempt {
            return Err(StoreError::conflict(
                "worker checkpoint progress belongs to another instance",
            ));
        }

        let state = match (&record.state, &report.state) {
            (State::Creating, State::Sealing)
            | (State::Creating | State::Sealing, State::Captured) => {
                record.manifest.clone_from(&report.manifest);
                report.state.clone()
            }
            (State::Creating, State::Creating)
            | (State::Sealing, State::Sealing)
            | (State::Creating | State::Sealing, State::Failed { .. }) => report.state.clone(),
            (State::Deleting, State::Deleted) => {
                record.manifest = None;
                State::Deleted
            }
            _ => continue,
        };
        if state == record.state && record.last_error == report.last_error {
            continue;
        }

        record.state = state;
        record.last_error.clone_from(&report.last_error);
        observe(connection, &record, now)?;
    }
    Ok(())
}

// A serving replica of a workload, captured without stopping, so the workload
// never sees it go.
fn replica_of(
    connection: &Connection,
    workload: &Workload,
    instance: &Instance,
    request: &CreateRequest,
) -> Result<ReplicaOf> {
    if !request.keep_running {
        return Err(StoreError::conflict(
            "a workload's replica can only be checkpointed with keep_running",
        ));
    }

    let Some(replica) = workload.replicas.iter().find(
        |replica| matches!(replica.state, workload::State::Bound { instance: id } if id == instance.id),
    ) else {
        return Err(StoreError::conflict(
            "checkpoints take a replica that serves its workload",
        ));
    };
    check_replica(connection, instance)?;
    Ok(ReplicaOf {
        workload: workload.id,
        ordinal: replica.ordinal,
    })
}

fn check_replica(connection: &Connection, instance: &Instance) -> Result<()> {
    check_saves(instance)?;
    check_capturable(connection, instance)?;
    check_running(instance)
}

// Records a checkpoint of a running instance and the stop that captures it.
pub(crate) fn insert(
    connection: &Connection,
    request: &CreateRequest,
    instance: &Instance,
    created_by: Option<Principal>,
    purpose: Purpose,
    now: UnixMillis,
) -> Result<Checkpoint> {
    // A restored guest would hold the password of a user the attempt's end
    // dropped.
    if !instance.spec.secrets.credentials.is_empty() {
        return Err(StoreError::conflict(
            "an instance with issued credentials cannot be checkpointed or moved",
        ));
    }

    if records::exists(connection, OPERATION_EXISTS, [request.request_id])? {
        return Err(StoreError::conflict(
            "request ID belongs to an existing instance operation",
        ));
    }

    validate_name(request.name.as_deref())?;
    // A replica sleeps in a checkpoint like any sandbox's: `replica` marks one
    // that only forks, which this one never does.
    let replica = match workloads::get_owner(connection, instance.id)? {
        Some(workload) if purpose != Purpose::Kept => {
            if purpose != Purpose::Move {
                workloads::check_settled(&workload, instance)?;
            }

            check_replica(connection, instance)?;
            None
        }
        Some(workload) => Some(replica_of(connection, &workload, instance, request)?),
        None => {
            check_standalone(connection, instance)?;
            None
        }
    };
    if operation_busy(connection, instance.id)? {
        return Err(StoreError::busy(
            "another checkpoint operation of the instance is still in progress",
        ));
    }

    if purpose != Purpose::Save {
        let mut saved = instances::find(connection, instance.id)?;
        saves::give_way(connection, &mut saved)?;
        update_instance(connection, &saved, now)?;
    }

    // A capture that keeps the sandbox running has no stop to wait for; the
    // record itself tracks it.
    if !request.keep_running {
        request_in_transaction(
            connection,
            None,
            instance.id,
            request.request_id,
            OperationKind::Stop,
            // The controller captures an in-place checkpoint on its own.
            if purpose.in_place() {
                Origin::Rollout
            } else {
                Origin::Operator
            },
            now,
        )?;
    }

    let record = Checkpoint {
        created_by,
        project: instance.project,
        last_error: None,
        id: CheckpointId::new(),
        name: request.name.clone(),
        instance: instance.id,
        holder: instance.worker,
        source_attempt: instance.attempt,
        create_request: request.request_id,
        state: State::Creating,
        manifest: None,
        restores: Vec::new(),
        filled_by: None,
        export: None,
        copy: None,
        purpose,
        keep_running: request.keep_running,
        page_cache: request.page_cache,
        // An in-place checkpoint leaves its volumes where they are.
        volumes: if purpose.in_place() {
            Vec::new()
        } else {
            mounted_volumes(connection, instance)?
        },
        replica,
        secrets: secrets::readable(connection, instance)?,
        shared: false,
    };
    records::execute(
        connection,
        INSERT_CHECKPOINT,
        params![
            record.id,
            record.name,
            record.instance,
            record.state.kind().as_str(),
            records::encode(&record)?,
            record.project
        ],
    )?;
    record_event(connection, None, &record, now)?;
    if !purpose.in_place() {
        let mounted: Vec<_> = instance.spec.volumes().collect();
        volume_keys::keep_for_checkpoint(connection, record.id, &mounted)?;
    }

    receipts::insert(
        connection,
        Scope::Project(instance.project),
        RequestKind::Checkpoint,
        request.request_id,
        &Receipt::Create {
            selector: request.instance.clone(),
            checkpoint: record.id,
            name: record.name.clone(),
            keep_running: request.keep_running,
            page_cache: request.page_cache,
        },
        now,
    )?;
    Ok(record)
}

// Records a checkpoint for somebody who may keep it, held to the project's quota.
pub(crate) fn admit_kept(
    connection: &Connection,
    home: Option<ProjectId>,
    request: &CreateRequest,
    instance: &Instance,
    created_by: Option<Principal>,
    now: UnixMillis,
) -> Result<Checkpoint> {
    quota::admit(
        connection,
        home,
        instance.project,
        &quota::capture_estimate(&instance.spec, &mounted_volumes(connection, instance)?),
    )?;
    insert(
        connection,
        request,
        instance,
        created_by,
        Purpose::Kept,
        now,
    )
}

// The specs of the volumes `instance` mounts, in the order of its mounts.
pub(crate) fn mounted_volumes(
    connection: &Connection,
    instance: &Instance,
) -> Result<Vec<volume::Spec>> {
    instance
        .spec
        .mounts
        .iter()
        .map(|mount| Ok(volumes::find(connection, mount.volume)?.spec))
        .collect()
}

pub(crate) fn pins_instance(connection: &Connection, instance: InstanceId) -> Result<bool> {
    records::exists(connection, PINS_INSTANCE, [instance])
}

pub(crate) fn operation_busy(connection: &Connection, instance: InstanceId) -> Result<bool> {
    records::exists(connection, OPERATION_BUSY, [instance])
}

// The checkpoints that an instance stopped in, to go on from them.
fn in_place(connection: &Connection, instance: InstanceId) -> Result<Vec<Checkpoint>> {
    let mut records: Vec<Checkpoint> =
        records::list(connection, LIST_LEFT_OF_INSTANCE, [instance])?;
    records.retain(|record| record.purpose.in_place());
    Ok(records)
}

// The checkpoint that an ended instance resumes from in its place, if it has
// one.
pub(crate) fn resumable(
    connection: &Connection,
    instance: &Instance,
) -> Result<Option<Checkpoint>> {
    Ok(in_place(connection, instance.id)?
        .into_iter()
        .find(|record| {
            record.source_attempt == instance.attempt
                && !matches!(record.state, State::Failed { .. } | State::Deleting)
        }))
}

// Deletes a save of no more use. A worker that still takes it finishes first.
pub(crate) fn drop_save(connection: &Connection, id: CheckpointId) -> Result<()> {
    let record = find(connection, id)?;
    if matches!(record.state, State::Restoring { .. }) {
        return Err(StoreError::busy(
            "the sandbox is still resuming from the save",
        ));
    }
    drop_record(connection, record)
}

// The same for what a sandbox slept in, whatever its worker was doing with it
// when it went away.
pub(crate) fn drop_sleep(connection: &Connection, id: CheckpointId) -> Result<()> {
    drop_record(connection, find(connection, id)?)
}

// Deletes a checkpoint that was taken for a fork, unless somebody did.
pub(crate) fn drop_forked(
    connection: &Connection,
    id: CheckpointId,
    now: UnixMillis,
) -> Result<()> {
    let before = find(connection, id)?;
    drop_record(connection, before.clone())?;
    record_event(connection, Some(&before), &find(connection, id)?, now)
}

// What is left of captures that failed goes with their instance.
pub(crate) fn drop_failed(connection: &Connection, instance: InstanceId) -> Result<()> {
    for record in records::list::<Checkpoint>(connection, LIST_CHECKPOINTS_OF_INSTANCE, [instance])?
    {
        if matches!(record.state, State::Failed { .. }) {
            drop_record(connection, record)?;
        }
    }
    Ok(())
}

// Ends a restore on a worker that went away in the middle of it.
pub(crate) fn interrupt_restore(connection: &Connection, id: CheckpointId) -> Result<()> {
    let mut record = find(connection, id)?;
    if let State::Restoring { request_id, .. } = record.state {
        let reason = "the worker went away during the restore".to_owned();
        fail_operation(connection, request_id, reason.clone())?;
        record.last_error = Some(reason);
        record.state = State::Ready;
        update_checkpoint(connection, &record)?;
    }
    Ok(())
}

fn drop_record(connection: &Connection, mut record: Checkpoint) -> Result<()> {
    if record.state == State::Deleted {
        return Ok(());
    }

    if failure::lost(connection, record.holder)? {
        forget(&mut record);
    } else {
        record.state = State::Deleting;
    }
    update_checkpoint(connection, &record)
}

// Takes a checkpoint whose worker was lost, with its files, for deleted.
fn forget(record: &mut Checkpoint) {
    record.manifest = None;
    record.state = State::Deleted;
}

// Has `node` copy a checkpoint, or no worker.
pub(crate) fn copy_to(
    connection: &Connection,
    id: CheckpointId,
    node: Option<NodeId>,
) -> Result<()> {
    let mut record = find(connection, id)?;
    if record.copy.as_ref().map(|copy| copy.node) != node {
        record.copy = node.map(|node| Copied { node, whole: false });
        update_checkpoint(connection, &record)?;
    }
    Ok(())
}

// Makes the worker with the whole copy the checkpoint's holder. Answers the
// record as it was.
pub(crate) fn land(connection: &Connection, id: CheckpointId) -> Result<Checkpoint> {
    let left = find(connection, id)?;
    let copy = left
        .copy
        .as_ref()
        .filter(|copy| copy.whole)
        .ok_or_else(|| StoreError::conflict("no worker has a whole copy of the checkpoint"))?;
    update_checkpoint(
        connection,
        &Checkpoint {
            holder: copy.node,
            ..left.clone()
        },
    )?;
    Ok(left)
}

// Discards the instance's in-place checkpoints once something other than a
// restore changes what it would resume into, such as a volume restored from a
// backup.
pub(crate) fn discard_in_place(connection: &Connection, instance: InstanceId) -> Result<()> {
    for mut record in in_place(connection, instance)? {
        if matches!(record.state, State::Ready) {
            record.state = State::Deleting;
            update_checkpoint(connection, &record)?;
        }
    }
    Ok(())
}

// The same when a lost worker took their files with it.
pub(crate) fn forget_in_place(connection: &Connection, instance: InstanceId) -> Result<()> {
    for mut record in in_place(connection, instance)? {
        forget(&mut record);
        update_checkpoint(connection, &record)?;
    }
    Ok(())
}

impl ControllerStore {
    pub fn checkpoint_restore_target(
        &self,
        target: impl Into<Target<CheckpointId>>,
        request: RequestId,
    ) -> Result<Checkpoint> {
        self.mutation_target(&target.into(), request, Mutation::Restore)
    }

    pub fn checkpoint_remove_target(
        &self,
        target: impl Into<Target<CheckpointId>>,
        request: RequestId,
    ) -> Result<Checkpoint> {
        self.mutation_target(&target.into(), request, Mutation::Remove)
    }

    fn mutation_target(
        &self,
        target: &Target<CheckpointId>,
        request: RequestId,
        mutation: Mutation,
    ) -> Result<Checkpoint> {
        let tx = self.connection.snapshot()?;
        match replayed(&tx, self.scope, target, request, mutation)? {
            Some(record) => Ok(record),
            None => find_mutable(&tx, self.scope, target),
        }
    }

    pub fn replay_create_checkpoint(&self, request: &CreateRequest) -> Result<Option<Checkpoint>> {
        let tx = self.connection.snapshot()?;
        replayed_creation(&tx, self.scope, request)
    }

    // The checkpoints whose next state depends on their instance.
    pub fn list_settling_checkpoints(&self) -> Result<Vec<Checkpoint>> {
        records::list(&self.connection, LIST_SETTLING, [])
    }

    pub fn page_checkpoints(&self, after: Option<&str>) -> Result<Page<Checkpoint>> {
        records::page(
            &self.connection,
            PAGE_CHECKPOINTS,
            params![self.scope.glob(), after],
        )
    }

    pub fn list_checkpoints(&self) -> Result<Vec<Checkpoint>> {
        records::list(&self.connection, LIST_CHECKPOINTS, [self.scope.glob()])
    }

    pub fn find_checkpoint(&self, target: impl Into<Target<CheckpointId>>) -> Result<Checkpoint> {
        named::find_named(&self.connection, self.scope, target)
    }

    pub fn find_forkable_checkpoint(
        &self,
        target: impl Into<Target<CheckpointId>>,
    ) -> Result<Checkpoint> {
        let tx = self.connection.snapshot()?;
        find_forkable(&tx, self.scope, target)
    }

    // Lets the projects below fork the checkpoint and name it as a seed, or no
    // longer.
    pub fn share_checkpoint(
        &mut self,
        target: impl Into<Target<CheckpointId>>,
        shared: bool,
    ) -> Result<Checkpoint> {
        let tx = self.connection.write()?;
        let mut record: Checkpoint = named::find_named(&tx, self.scope, target)?;
        check_kept(&record)?;
        if shared {
            secrets::check_shared(&tx, &record.secrets)?;
        }

        record.shared = shared;
        update_checkpoint(&tx, &record)?;
        tx.commit()?;
        Ok(record)
    }

    // The checkpoints that `node` holds and another worker restores, or that
    // `node` restores or copies from another holder, with the workers that read
    // them, and those that `node` has a copy of.
    pub fn checkpoint_routes(&self, node: NodeId) -> Result<Vec<CheckpointRoute>> {
        let tx = self.connection.snapshot()?;
        let workers: BTreeMap<AttemptId, NodeId> = instances::list_live(&tx, Scope::All)?
            .into_iter()
            .map(|instance| (instance.attempt, instance.worker))
            .collect();
        let records: Vec<Checkpoint> = records::list(&tx, LIST_ALL_CHECKPOINTS, [])?;
        Ok(records
            .into_iter()
            .filter(|record| matches!(record.state, State::Ready | State::Restoring { .. }))
            .filter_map(|record| {
                let readers: BTreeSet<NodeId> = record
                    .restores
                    .iter()
                    .filter_map(|attempt| workers.get(attempt).copied())
                    .chain(record.copy.as_ref().map(|copy| copy.node))
                    .filter(|reader| *reader != record.holder)
                    .collect();
                (record.holder == node || readers.contains(&node)).then(|| CheckpointRoute {
                    checkpoint: record.id,
                    holder: record.holder,
                    readers: readers.into_iter().collect(),
                    copy: record.copy,
                })
            })
            .filter(|route| !route.readers.is_empty() || route.copy.is_some())
            .collect())
    }

    // The worker that copies a checkpoint has all of it.
    pub fn finish_checkpoint_copy(&mut self, id: CheckpointId, node: NodeId) -> Result<()> {
        let tx = self.connection.write()?;
        let mut record = find(&tx, id)?;
        let Some(copy) = record.copy.as_mut().filter(|copy| copy.node == node) else {
            return Err(StoreError::conflict(
                "the checkpoint is not copied to this worker",
            ));
        };
        if !copy.whole {
            copy.whole = true;
            update_checkpoint(&tx, &record)?;
            tx.commit()?;
        }
        Ok(())
    }

    pub fn checkpoint_busy(&self, instance: InstanceId) -> Result<bool> {
        operation_busy(&self.connection, instance)
    }

    pub fn create_checkpoint(
        &mut self,
        request: &CreateRequest,
        now: UnixMillis,
    ) -> Result<Checkpoint> {
        let tx = self.connection.write()?;
        if let Some(record) = replayed_creation(&tx, self.scope, request)? {
            return Ok(record);
        }

        if request.request_id.is_internal() {
            return Err(StoreError::conflict(
                "checkpoint requires an operator request identity",
            ));
        }

        let instance: Instance = named::find_named(&tx, self.scope, &request.instance)?;
        let actor = self.actor.clone();
        let record = admit_kept(&tx, self.home, request, &instance, actor, now)?;
        tx.commit()?;
        Ok(record)
    }

    // A durable sandbox's idle checkpoint, held to the snapshot quota as an
    // operator's is, since it stays until the next request.
    pub(crate) fn create_idle_checkpoint(
        &mut self,
        request: RequestId,
        instance: &Instance,
        now: UnixMillis,
    ) -> Result<Checkpoint> {
        let tx = self.connection.write()?;
        let existing: Vec<Checkpoint> =
            records::list(&tx, LIST_CHECKPOINTS_OF_INSTANCE, [instance.id])?;
        if let Some(record) = existing
            .into_iter()
            .find(|record| record.create_request == request)
        {
            return Ok(record);
        }

        quota::admit(
            &tx,
            self.home,
            instance.project,
            &quota::capture_estimate(&instance.spec, &[]),
        )?;
        let record = insert(
            &tx,
            &CreateRequest {
                request_id: request,
                instance: instance.id.to_string(),
                name: None,
                keep_running: false,
                page_cache: None,
            },
            instance,
            None,
            Purpose::Sleep,
            now,
        )?;
        tx.commit()?;
        Ok(record)
    }

    pub fn restore_checkpoint(
        &mut self,
        target: impl Into<Target<CheckpointId>>,
        request: RequestId,
        now: UnixMillis,
    ) -> Result<Checkpoint> {
        self.restore(target.into(), request, Origin::Operator, now)
    }

    // The restore a durable sandbox's next request asks for.
    pub(crate) fn restore_idle_checkpoint(
        &mut self,
        id: CheckpointId,
        request: RequestId,
        now: UnixMillis,
    ) -> Result<Checkpoint> {
        self.restore(id.into(), request, Origin::Rollout, now)
    }

    fn restore(
        &mut self,
        target: Target<CheckpointId>,
        request: RequestId,
        origin: Origin<'_>,
        now: UnixMillis,
    ) -> Result<Checkpoint> {
        let tx = self.connection.write()?;
        if let Some(record) = replayed(&tx, self.scope, &target, request, Mutation::Restore)? {
            return Ok(record);
        }

        let before = find_mutable(&tx, self.scope, &target)?;
        let instance = instances::find(&tx, before.instance)?;
        // What Capsid restores on its own has stopped.
        let stopped = !matches!(origin, Origin::Operator)
            || instance.desired == DesiredState::Stopped && terminated(&tx, &instance)?;
        let record = if stopped {
            restore_in(&tx, self.home, before.clone(), request, origin, now)?
        } else {
            roll_back(&tx, self.home, before.clone(), instance, request, now)?
        };
        record_event(&tx, Some(&before), &record, now)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Checkpoint,
            request,
            &Receipt::Restore {
                selector: target.to_string(),
                checkpoint: record.id,
            },
            now,
        )?;
        tx.commit()?;
        Ok(record)
    }

    // Starts the sandbox that `roll_back` stopped.
    pub fn start_restore(&mut self, id: CheckpointId, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let mut record = find(&tx, id)?;
        let State::Restoring {
            request_id,
            attempt: None,
        } = record.state
        else {
            return Err(StoreError::conflict("the restore already started"));
        };
        let instance = instances::find(&tx, record.instance)?;
        let operation = find_operation_for_request(&tx, request_id)?;
        let started = instances::resume_accepted(&tx, instance, operation, now)?;
        record.restores.push(started.attempt);
        record.state = State::Restoring {
            request_id,
            attempt: Some(started.attempt),
        };
        update_checkpoint(&tx, &record)?;
        tx.commit()
    }

    pub fn remove_checkpoint(
        &mut self,
        target: impl Into<Target<CheckpointId>>,
        request: RequestId,
        now: UnixMillis,
    ) -> Result<Checkpoint> {
        let target = target.into();
        let tx = self.connection.write()?;
        if let Some(record) = replayed(&tx, self.scope, &target, request, Mutation::Remove)? {
            return Ok(record);
        }

        let before = find_mutable(&tx, self.scope, &target)?;
        let mut record = before.clone();
        if record.state.busy() {
            return Err(StoreError::conflict(
                "checkpoint operation still owns its files",
            ));
        }

        if !matches!(record.state, State::Deleted) {
            record.state = State::Deleting;
            update_checkpoint(&tx, &record)?;
            record_event(&tx, Some(&before), &record, now)?;
        }

        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Checkpoint,
            request,
            &Receipt::Remove {
                selector: target.to_string(),
                checkpoint: record.id,
            },
            now,
        )?;
        tx.commit()?;
        Ok(record)
    }

    // Asks the worker that holds the checkpoint to copy it to the controllers.
    pub fn export_checkpoint(
        &mut self,
        target: impl Into<Target<CheckpointId>>,
    ) -> Result<Checkpoint> {
        let target = target.into();
        check_kept(&self.find_checkpoint(&target)?)?;
        self.relay_checkpoint(target)
    }

    // The same for a worker that reads the checkpoint and can't reach its holder.
    pub fn relay_checkpoint(
        &mut self,
        target: impl Into<Target<CheckpointId>>,
    ) -> Result<Checkpoint> {
        let tx = self.connection.write()?;
        let mut record: Checkpoint = named::find_named(&tx, self.scope, target)?;
        if record.export.is_none() {
            request_export(&mut record)?;
            update_checkpoint(&tx, &record)?;
        }

        tx.commit()?;
        Ok(record)
    }

    pub fn finish_checkpoint_export(&mut self, id: CheckpointId) -> Result<()> {
        let tx = self.connection.write()?;
        let mut record = find(&tx, id)?;
        if record.export != Some(Export::Requested) {
            return Err(StoreError::conflict("checkpoint export was not requested"));
        }

        record.export = Some(Export::Ready);
        update_checkpoint(&tx, &record)?;
        tx.commit()
    }

    pub fn observe_checkpoint(&mut self, record: &Checkpoint, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        observe(&tx, record, now)?;
        tx.commit()
    }
}

// Restores a save into its sandbox on the worker it went to, where the restore
// fills its volumes.
pub(crate) fn restore_filling(
    connection: &Connection,
    home: Option<ProjectId>,
    record: Checkpoint,
    request: RequestId,
    now: UnixMillis,
) -> Result<()> {
    let record = restore_in(connection, home, record, request, Origin::Rollout, now)?;
    update_checkpoint(
        connection,
        &Checkpoint {
            filled_by: record.restores.last().copied(),
            ..record
        },
    )
}

// Whether `request` may restore the checkpoint into its instance.
fn check_restorable(
    connection: &Connection,
    record: &Checkpoint,
    request: RequestId,
) -> Result<()> {
    if records::exists(connection, OPERATION_EXISTS, [request])? {
        return Err(StoreError::conflict(
            "request ID belongs to an existing instance operation",
        ));
    }

    if !matches!(record.state, State::Ready) {
        return Err(StoreError::conflict("checkpoint is not ready for restore"));
    }

    if record.replica.is_some() {
        return Err(StoreError::conflict(
            "a replica's checkpoint only forks; its workload owns the replica",
        ));
    }

    if operation_busy(connection, record.instance)? {
        return Err(StoreError::busy(
            "another checkpoint operation of the instance is still in progress",
        ));
    }
    Ok(())
}

// Has a sandbox that runs stop, without its grace period, and accepts the start
// from the checkpoint that follows.
fn roll_back(
    connection: &Connection,
    home: Option<ProjectId>,
    mut record: Checkpoint,
    instance: Instance,
    request: RequestId,
    now: UnixMillis,
) -> Result<Checkpoint> {
    check_restorable(connection, &record, request)?;
    if relocations::under_way(connection, instance.id)?.is_some() {
        return Err(StoreError::busy("the sandbox is moving to another worker"));
    }

    let origin = Origin::Operator;
    instances::accept_after_stop(
        connection,
        home,
        instance,
        request,
        OperationKind::Start,
        origin,
        now,
    )?;
    record.last_error = None;
    record.state = State::Restoring {
        request_id: request,
        attempt: None,
    };
    update_checkpoint(connection, &record)?;
    Ok(record)
}

// Restores a checkpoint into its instance, whose last attempt has ended.
pub(crate) fn restore_in(
    connection: &Connection,
    home: Option<ProjectId>,
    mut record: Checkpoint,
    request: RequestId,
    origin: Origin<'_>,
    now: UnixMillis,
) -> Result<Checkpoint> {
    check_restorable(connection, &record, request)?;
    if record.purpose.in_place()
        && instances::find(connection, record.instance)?.attempt != record.source_attempt
    {
        return Err(StoreError::conflict(
            "the sandbox ran again after its in-place checkpoint",
        ));
    }

    // Once it may run here, its standby must not.
    let mut resting = instances::find(connection, record.instance)?;
    if resting
        .sleep
        .as_ref()
        .is_some_and(|sleep| sleep.checkpoint == record.id && sleep.standby.is_some())
    {
        standby::discard(connection, &mut resting, now)?;
        update_instance(connection, &resting, now)?;
        record.copy = None;
    }

    let operation = request_in_transaction(
        connection,
        home,
        record.instance,
        request,
        OperationKind::Start,
        origin,
        now,
    )?;
    let instance = instances::find(connection, record.instance)?;
    if operation.instance != instance.id {
        return Err(StoreError::conflict(
            "restore operation belongs to another instance",
        ));
    }

    record.restores.push(instance.attempt);
    record.state = State::Restoring {
        request_id: request,
        attempt: Some(instance.attempt),
    };
    update_checkpoint(connection, &record)?;
    Ok(record)
}

fn observe(connection: &Connection, record: &Checkpoint, now: UnixMillis) -> Result<()> {
    let old = find(connection, record.id)?;
    // A fork may have added a restore since the observer read the record.
    if old.instance != record.instance
        || old.source_attempt != record.source_attempt
        || old.create_request != record.create_request
        || !old.restores.starts_with(&record.restores)
    {
        return Err(StoreError::conflict(
            "checkpoint observation changed its accepted owner",
        ));
    }

    let mut record = record.clone();
    record.restores.clone_from(&old.restores);
    update_checkpoint(connection, &record)?;
    record_event(connection, Some(&old), &record, now)?;
    if let State::Failed { error, .. } = &record.state
        && !record.keep_running
    {
        fail_operation(connection, record.create_request, error.clone())?;
    }

    if let State::Failed {
        source_running: true,
        ..
    } = record.state
        && !record.keep_running
    {
        let mut instance = instances::find(connection, record.instance)?;
        if instance.attempt == record.source_attempt && instance.desired == DesiredState::Stopped {
            instance.desired = DesiredState::Running;
            instance.restart.phase = Phase::initial(instance.spec.restart);
            update_instance(connection, &instance, now)?;
        }
    }

    if let State::Restoring {
        attempt,
        request_id,
    } = old.state
        && matches!(record.state, State::Ready)
        && record.last_error.is_some()
    {
        let mut instance = instances::find(connection, record.instance)?;
        if attempt.is_none_or(|attempt| attempt == instance.attempt) {
            if attempt.is_some() {
                instance.desired = DesiredState::Stopped;
                instance.restart.phase = Phase::Suspended;
            }

            instance.stops_for = None;
            update_instance(connection, &instance, now)?;
            fail_operation(
                connection,
                request_id,
                record.last_error.clone().unwrap_or_default(),
            )?;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests;
