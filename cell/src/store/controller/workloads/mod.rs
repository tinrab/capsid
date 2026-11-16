mod scaling;

use rusqlite::{Connection, OptionalExtension, params};
use scaling::{
    desired, increment, reconcile_slots, start_rollout, validate_count, validate_template_change,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    ControllerStore, Resource, Selector, StoreError, find_instance, find_intent, find_volume,
    ledgers::{ensure_events, events_name, record_event},
    receipts::{self, RequestKind},
    records::{self, Named},
    resolve_mounts, save_intent, validate_mounts,
};
use crate::{
    autoscale::Action,
    domain::{
        DesiredState, Instance, InstanceId, JobRunId, Operation, OperationKind, ReplicaId,
        RequestId, RevisionId, Source, VolumeId, VolumeMount, WorkloadId,
    },
    drain::Mode,
    reason,
    restart::Origin,
    runs::{RunSource, RunState},
    workload::{
        AcquisitionState, DesiredSelection, Http, Kind, Lifecycle, MAX_WORKLOADS, Placement,
        PublicationTarget, Replica, Revision, Rollout, Selection, Spec, State, Template,
        UpdatePhase, UpdateSettings, UpdateStrategy, Workload,
    },
};

const EVENTS_ENABLED: &str =
    "SELECT json_extract(record, '$.spec.events') FROM workload_revisions WHERE id = ?1";

const OWNER: &str = "
    SELECT w.record FROM workloads w
    JOIN workload_launches l ON l.workload = w.id
    JOIN instances i ON i.creation_request = l.request
    WHERE i.id = ?1";

const LAUNCH_OWNER: &str = "
    SELECT w.record FROM workloads w
    JOIN workload_launches l ON l.workload = w.id
    WHERE l.request = ?1";

const CREATED: &str = "SELECT record FROM instances WHERE creation_request = ?1";

const PUBLISHED_REVISIONS: &str = "
    SELECT r.record FROM workloads w
    JOIN workload_revisions r ON r.id = json_extract(w.record, '$.revision')
    WHERE w.name IS NOT NULL
        AND json_extract(w.record, '$.job') IS NULL
        AND json_array_length(json_extract(r.record, '$.spec.published_ports')) > 0";

const INSTANCES: &str = "
    SELECT i.record FROM workload_launches l
    JOIN instances i ON i.creation_request = l.request
    WHERE l.workload = ?1 AND json_extract(i.record, '$.observed.kind') <> 'removed'
    ORDER BY i.id";

const IMAGES: &str = "
    SELECT DISTINCT json_extract(i.record, '$.spec.image') FROM instances i
    JOIN workload_launches l ON l.request = i.creation_request
    JOIN workloads w ON w.id = l.workload
    WHERE w.name IS NOT NULL";

impl Named for Workload {
    type Id = WorkloadId;

    const RESOURCE: Resource = Resource::Workload;

    const BY_ID: &'static str = "SELECT record FROM workloads WHERE id = ?1";

    const BY_NAME: &'static str = "SELECT record FROM workloads WHERE name = ?1";
}

fn template_mounts(
    connection: &Connection,
    template: &Template,
) -> Result<Vec<VolumeMount>, StoreError> {
    let mounts = resolve_mounts(connection, &template.launch.mounts)?;
    let target = match &template.placement {
        Placement::Local => None,
        Placement::Cluster { .. } => {
            if let Some(mount) = mounts.first() {
                Some(
                    find_volume(connection, &mount.volume.to_string())?
                        .worker
                        .ok_or_else(|| {
                            StoreError::Conflict(
                                "cluster mounts require a volume on an enrolled worker".into(),
                            )
                        })?,
                )
            } else {
                None
            }
        }
    };
    validate_mounts(connection, &mounts, target)?;
    Ok(mounts)
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Request {
    Queue {
        target: String,
        workload: WorkloadId,
        operation: Box<crate::autoscale::queue::Operation>,
        result: Box<crate::autoscale::queue::State>,
    },
    Deploy {
        spec: Box<Spec>,
        workload: WorkloadId,
        selection: DesiredSelection,
        #[serde(default)]
        job: Option<JobRunId>,
    },
    Rollback {
        target: String,
        workload: WorkloadId,
        revision: RevisionId,
        selection: DesiredSelection,
    },
    Autoscale {
        target: String,
        workload: WorkloadId,
        action: Action,
    },
    AutomaticScale {
        workload: WorkloadId,
        selection: DesiredSelection,
    },
    Scale {
        target: String,
        workload: WorkloadId,
        replicas: u16,
        selection: DesiredSelection,
    },
    Remove {
        target: String,
        workload: WorkloadId,
    },
    RetryJob {
        target: String,
        workload: WorkloadId,
        job: JobRunId,
        allow_unknown: bool,
    },
}

pub(crate) fn find(connection: &Connection, target: &str) -> Result<Workload, StoreError> {
    records::find_named(connection, target)
}

pub(crate) fn find_by_id(connection: &Connection, id: WorkloadId) -> Result<Workload, StoreError> {
    records::find(connection, Workload::BY_ID, [id], Resource::Workload, id)
}

pub(crate) fn revision(connection: &Connection, id: RevisionId) -> Result<Revision, StoreError> {
    records::find(
        connection,
        "SELECT record FROM workload_revisions WHERE id = ?1",
        [id],
        Resource::Revision,
        id,
    )
}

pub(crate) fn request(
    connection: &Connection,
    id: RequestId,
) -> Result<Option<Request>, StoreError> {
    receipts::get(connection, RequestKind::Workload, id)
}

pub(crate) fn save(connection: &Connection, workload: &Workload) -> Result<(), StoreError> {
    let old: Option<Workload> = records::get(connection, Workload::BY_ID, [workload.id])?;
    connection.execute(
        "UPDATE workloads SET name = ?1, record = ?2 WHERE id = ?3",
        params![
            (workload.state != Lifecycle::Removed).then_some(&workload.name),
            records::encode(workload)?,
            workload.id,
        ],
    )?;
    if let Some(old) = old {
        record_changes(connection, &old, workload)?;
    }
    Ok(())
}

fn record_changes(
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
    let now = crate::host::unix_millis()?;
    for event in events {
        record_event(connection, &name, event, now)?;
    }
    Ok(())
}

pub(crate) fn owner(
    connection: &Connection,
    instance: InstanceId,
) -> Result<Option<Workload>, StoreError> {
    records::get(connection, OWNER, [instance])
}

pub(crate) fn publisher(
    connection: &Connection,
    request: RequestId,
) -> Result<Option<WorkloadId>, StoreError> {
    let workload: Option<Workload> = records::get(connection, LAUNCH_OWNER, [request])?;
    Ok(workload.and_then(|workload| workload.managed_publications().then_some(workload.id)))
}

fn insert_revision(connection: &Connection, revision: &Revision) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO workload_revisions (id, workload, record) VALUES (?1, ?2, ?3)",
        params![revision.id, revision.workload, records::encode(revision)?],
    )?;
    super::workload_sources::insert(connection, revision.id)?;
    Ok(())
}

pub(crate) fn launch_allowed(
    connection: &Connection,
    request: RequestId,
) -> Result<bool, StoreError> {
    let Some(workload) = records::get::<Workload>(connection, LAUNCH_OWNER, [request])? else {
        return Ok(true);
    };
    Ok(workload.state == Lifecycle::Active
        && super::job_groups::admitted(connection, workload.id)?
        && workload.replicas.iter().any(|replica| {
            replica.run_request == request && replica.state == State::Pending
                || matches!(replica.state, State::Bound { .. })
                    && replica.rollout.as_ref().is_some_and(|rollout| {
                        rollout.selection.run_request == request && !rollout.phase.terminal()
                    })
        }))
}

pub(crate) fn created(
    connection: &Connection,
    request: RequestId,
) -> Result<Option<Instance>, StoreError> {
    records::get(connection, CREATED, [request])
}

fn insert_launch(
    connection: &Connection,
    workload: WorkloadId,
    selected: &Selection,
) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO workload_launches (request, workload, revision) VALUES (?1, ?2, ?3)",
        params![selected.run_request, workload, selected.revision],
    )?;
    Ok(())
}

fn begin_rollout(
    connection: &Connection,
    workload: &mut Workload,
    replica_id: ReplicaId,
    selected: Selection,
    settings: UpdateSettings,
) -> Result<(), StoreError> {
    let replica = workload
        .replicas
        .iter_mut()
        .find(|replica| replica.id == replica_id)
        .ok_or_else(|| {
            StoreError::Conflict("replica is no longer owned by this workload".into())
        })?;
    let State::Bound { instance } = replica.state else {
        return Err(StoreError::Conflict(
            "service has no serving instance".into(),
        ));
    };
    insert_launch(connection, workload.id, &selected)?;
    workload.revision = selected.revision;
    replica.rollout = Some(Rollout {
        migration: None,
        generation: workload.template_generation,
        previous_generation: replica.generation,
        selection: selected,
        previous: Selection {
            revision: replica.revision,
            run_request: replica.run_request,
        },
        previous_instance: instance,
        settings,
        phase: UpdatePhase::Preparing { blocked: None },
        stop: RequestId::new(),
        remove: RequestId::new(),
        cancel_stop: RequestId::new(),
        cancel_remove: RequestId::new(),
    });
    save(connection, workload)
}

fn start_node_migration(
    connection: &Connection,
    workload: &mut Workload,
) -> Result<(), StoreError> {
    if workload.job.is_some()
        || workload.state != Lifecycle::Active
        || workload.replicas.iter().any(|r| {
            r.rollout
                .as_ref()
                .is_some_and(|rollout| !rollout.phase.terminal())
                || matches!(r.state, State::Retiring { .. } | State::Deleting { .. })
        })
    {
        return Ok(());
    }

    let definition = revision(connection, workload.revision)?;
    if !matches!(definition.spec.placement, Placement::Cluster { .. })
        || definition.spec.launch.has_exclusive_storage()
        || !workload.managed_publications() && !definition.spec.launch.published_ports.is_empty()
    {
        return Ok(());
    }

    let now = crate::host::unix_millis()?;
    let mut selected = None;
    for replica in &workload.replicas {
        if replica.revision != workload.revision
            || replica.generation != workload.template_generation
        {
            continue;
        }

        let State::Bound { instance } = replica.state else {
            continue;
        };
        let instance = find_instance(connection, instance)?;
        let Some(node) = instance.worker else {
            continue;
        };
        let Some(cause) = super::drain::draining(connection, node)? else {
            continue;
        };
        let Some(policy) = super::drain::policy(connection, node)? else {
            continue;
        };
        if matches!(policy.mode, Mode::Draining { deadline_ms } if now >= deadline_ms)
            || instance.desired != DesiredState::Running
            || instance.spec.has_exclusive_storage()
            || manual_stop(connection, &instance)?
        {
            continue;
        }

        if replica.rollout.as_ref().is_some_and(|rollout| {
            rollout.migration.as_ref() == Some(&cause)
                && matches!(rollout.phase, UpdatePhase::Failed { .. })
        }) {
            continue;
        }

        selected = Some((replica.id, cause));
        break;
    }

    if let Some((replica, cause)) = selected {
        begin_rollout(
            connection,
            workload,
            replica,
            Selection {
                revision: workload.revision,
                run_request: RequestId::new(),
            },
            workload.update.clone(),
        )?;
        if let Some(rollout) = workload
            .replicas
            .iter_mut()
            .find(|r| r.id == replica)
            .and_then(|r| r.rollout.as_mut())
        {
            rollout.migration = Some(cause);
        }

        save(connection, workload)?;
    }
    Ok(())
}

fn manual_stop(connection: &Connection, instance: &Instance) -> Result<bool, StoreError> {
    let operation: Operation = records::decode(&connection.query_row(
        "SELECT record FROM operations WHERE id = ?1",
        [instance.operation],
        |row| row.get::<_, String>(0),
    )?)?;
    Ok(operation.source.is_operator()
        && matches!(
            operation.action,
            OperationKind::Stop | OperationKind::Remove
        ))
}

fn cleanup_request(
    tx: &rusqlite::Transaction<'_>,
    instance: InstanceId,
    request: RequestId,
    action: OperationKind,
) -> Result<Operation, StoreError> {
    let old: Option<Operation> = records::get(
        tx,
        "SELECT record FROM operations WHERE request = ?1",
        [request],
    )?;
    let operator = old.is_some_and(|operation| operation.source.is_operator());
    super::request_in_transaction(
        tx,
        instance,
        request,
        action,
        if operator {
            Origin::Operator
        } else {
            Origin::Rollout
        },
    )
}

pub(crate) fn deploy_with_source(
    tx: &rusqlite::Transaction<'_>,
    id: RequestId,
    spec: Spec,
    source: Option<&RunSource>,
) -> Result<Workload, StoreError> {
    spec.validate()?;
    if let Some(old) = receipts::get::<Request>(tx, RequestKind::Workload, id)? {
        return match old {
            Request::Deploy {
                spec: original,
                workload,
                ..
            } if *original == spec => find_by_id(tx, workload),
            _ => Err(StoreError::Conflict(
                "workload request ID was already used with different input".into(),
            )),
        };
    }

    let declared = spec.clone();
    super::egress::validate_selection(tx, spec.template.launch.egress)?;
    if spec.template.events {
        ensure_events(tx, &events_name(&spec.template.name))?;
    }

    if matches!(spec.template.launch.source, Source::Template(_)) && source.is_none() {
        return Err(StoreError::Conflict(
            "template workloads require source resolution before acceptance".into(),
        ));
    }

    let mut spec = spec;
    super::private_network::validate_attachment(tx, spec.template.launch.private_network.as_ref())?;
    let mut workload = match find(tx, &spec.template.name) {
        Ok(mut old) => {
            if super::job_groups::membership(tx, old.id)?.is_some() {
                return Err(StoreError::Conflict("group members are immutable; replay their accepted submission or use workload retry".into()));
            }

            if old.state != Lifecycle::Active {
                return Err(StoreError::Conflict(
                    "workload removal is in progress".into(),
                ));
            }

            spec.replicas = super::autoscale::configured_count(
                tx,
                &old,
                spec.autoscale.as_ref(),
                spec.replicas,
            )?;
            let current = revision(tx, old.revision)?;
            if old.desired_replicas != spec.replicas
                && !old.managed_publications()
                && !current.spec.launch.published_ports.is_empty()
            {
                return Err(StoreError::Conflict(
                    "job publications are owned by each run; remove and redeploy to scale".into(),
                ));
            }

            if current.spec != spec.template {
                super::autoscale_queue::supersede(tx, old.id, "template updated")?;
                validate_template_change(tx, &old, &current.spec, &spec.template, spec.replicas)?;
                super::ledgers::check(tx, &spec.template.launch.ledgers)?;
                let next = Revision {
                    workspaces: super::workspaces::declarations::resolve(
                        tx,
                        &spec.template.launch.workspaces,
                    )?,
                    id: RevisionId::new(),
                    workload: old.id,
                    spec: spec.template.clone(),
                    mounts: template_mounts(tx, &spec.template)?,
                };
                insert_revision(tx, &next)?;
                old.revision = next.id;
                old.template_generation = increment(old.template_generation)?;
                old.generation = increment(old.generation)?;
                old.update = spec.template.effective_update();
            } else if old.desired_replicas != spec.replicas || old.failover != spec.failover {
                old.generation = increment(old.generation)?;
            }

            old.desired_replicas = spec.replicas;
            old.failover = spec.failover;
            old
        }
        Err(StoreError::NotFound {
            resource: Resource::Workload,
            ..
        }) => {
            records::ensure_capacity(
                tx,
                "SELECT COUNT(*) FROM workloads WHERE name IS NOT NULL",
                [],
                MAX_WORKLOADS as u64,
                StoreError::Busy("local workload capacity is full"),
            )?;

            let workload = Workload {
                failover: spec.failover,
                generation: 1,
                template_generation: 1,
                update: spec.template.effective_update(),
                id: WorkloadId::new(),
                name: spec.template.name.clone(),
                revision: RevisionId::new(),
                state: Lifecycle::Active,
                job: (spec.template.kind == Kind::Job).then(JobRunId::new),
                replicas: Vec::new(),
                desired_replicas: spec.replicas,
            };
            tx.execute(
                "INSERT INTO workloads (id, name, record) VALUES (?1, ?2, ?3)",
                params![workload.id, workload.name, records::encode(&workload)?],
            )?;
            super::ledgers::check(tx, &spec.template.launch.ledgers)?;
            insert_revision(
                tx,
                &Revision {
                    workspaces: super::workspaces::declarations::resolve(
                        tx,
                        &spec.template.launch.workspaces,
                    )?,
                    id: workload.revision,
                    workload: workload.id,
                    spec: spec.template.clone(),
                    mounts: template_mounts(tx, &spec.template)?,
                },
            )?;
            super::jobs::insert_initial(tx, &workload)?;
            workload
        }
        Err(error) => return Err(error),
    };
    if let Some(source) = source {
        let revision = revision(tx, workload.revision)?;
        let current = super::workload_sources::find(tx, workload.revision)?;
        if current.state == AcquisitionState::Deferred {
            super::workload_sources::accept_template(tx, &revision, source)?;
        }
    }

    if super::autoscale::configure(tx, &workload, declared.autoscale.as_ref())? {
        workload.generation = increment(workload.generation)?;
    }

    reconcile_slots(tx, &mut workload)?;
    start_rollout(tx, &mut workload)?;
    save(tx, &workload)?;
    receipts::insert(
        tx,
        RequestKind::Workload,
        id,
        &Request::Deploy {
            spec: Box::new(declared),
            workload: workload.id,
            selection: desired(&workload),
            job: workload.job,
        },
    )?;
    Ok(workload)
}

pub(crate) fn retire_selected(
    tx: &rusqlite::Transaction<'_>,
    workload: &mut Workload,
    target: &PublicationTarget,
) -> Result<(), StoreError> {
    let replica = workload
        .replicas
        .iter_mut()
        .find(|replica| {
            replica.state
                == State::Bound {
                    instance: target.instance,
                }
                && replica.revision == target.revision
        })
        .ok_or_else(|| StoreError::Conflict("selected idle replica is no longer current".into()))?;
    let instance = find_instance(tx, target.instance)?;
    if instance.attempt != target.attempt || instance.desired != DesiredState::Running {
        return Err(StoreError::Conflict(
            "selected idle attempt is no longer current".into(),
        ));
    }
    scaling::retire(tx, replica, workload.update.drain_timeout_ms)
}

pub(crate) fn scale_in_transaction(
    tx: &rusqlite::Transaction<'_>,
    workload: &mut Workload,
    replicas: u16,
) -> Result<(), StoreError> {
    if workload.state != Lifecycle::Active || workload.job.is_some() {
        return Err(StoreError::Conflict(
            "only active services can scale; finite jobs use explicit retry".into(),
        ));
    }

    let template = revision(tx, workload.revision)?;
    validate_count(replicas, template.spec.launch.has_exclusive_storage())?;
    if workload.desired_replicas != replicas {
        workload.generation = increment(workload.generation)?;
    }

    workload.desired_replicas = replicas;
    reconcile_slots(tx, workload)?;
    start_rollout(tx, workload)?;
    save(tx, workload)?;
    Ok(())
}

impl ControllerStore {
    pub(crate) fn manually_stopped(&self, instance: &Instance) -> Result<bool, StoreError> {
        manual_stop(&self.connection, instance)
    }

    pub(crate) fn service_request(
        &mut self,
        instance: InstanceId,
        request: RequestId,
        action: OperationKind,
    ) -> Result<Operation, StoreError> {
        let tx = self.connection.write()?;
        let operation = cleanup_request(&tx, instance, request, action)?;
        tx.commit()?;
        Ok(operation)
    }

    pub(crate) fn publication_memory_mib(&self) -> Result<u64, StoreError> {
        let revisions: Vec<Revision> = records::list(&self.connection, PUBLISHED_REVISIONS, [])?;
        let additional: u64 = revisions
            .iter()
            .map(|revision| revision.spec.http.as_ref().map_or(0, Http::memory_mib))
            .sum();
        Ok(revisions.len() as u64 * crate::publication::RESERVATION_MIB + additional)
    }

    pub(crate) fn replay_deploy_workload(
        &self,
        id: RequestId,
        spec: &Spec,
    ) -> Result<Option<Workload>, StoreError> {
        match receipts::get::<Request>(&self.connection, RequestKind::Workload, id)? {
            Some(Request::Deploy {
                spec: original,
                workload,
                ..
            }) if original.as_ref() == spec => find_by_id(&self.connection, workload).map(Some),
            Some(_) => Err(StoreError::Conflict(
                "workload request ID was already used with different input".into(),
            )),
            None => Ok(None),
        }
    }

    pub(crate) fn get_workload_selection(
        &self,
        id: RequestId,
    ) -> Result<Option<DesiredSelection>, StoreError> {
        Ok(
            match receipts::get::<Request>(&self.connection, RequestKind::Workload, id)? {
                Some(
                    Request::Deploy { selection, .. }
                    | Request::Rollback { selection, .. }
                    | Request::Scale { selection, .. }
                    | Request::AutomaticScale { selection, .. },
                ) => Some(selection),
                _ => None,
            },
        )
    }

    pub(crate) fn replay_scale_workload(
        &self,
        target: &str,
        id: RequestId,
        replicas: u16,
    ) -> Result<Option<Workload>, StoreError> {
        match receipts::get::<Request>(&self.connection, RequestKind::Workload, id)? {
            Some(Request::Scale {
                target: original,
                workload,
                replicas: accepted,
                ..
            }) if accepted == replicas
                && (target == original || target == workload.to_string()) =>
            {
                find_by_id(&self.connection, workload).map(Some)
            }
            Some(_) => Err(StoreError::Conflict(
                "workload request ID already used with different input".into(),
            )),
            None => Ok(None),
        }
    }

    pub fn list_workload_revisions(&self, target: &str) -> Result<Vec<Revision>, StoreError> {
        let workload = find(&self.connection, target)?;
        records::list(
            &self.connection,
            "SELECT record FROM workload_revisions WHERE workload = ?1 ORDER BY rowid",
            [workload.id],
        )
    }

    pub(crate) fn list_workload_instances(
        &self,
        id: WorkloadId,
    ) -> Result<Vec<Instance>, StoreError> {
        records::list(&self.connection, INSTANCES, [id])
    }

    pub(crate) fn list_workload_images(&self) -> Result<Vec<String>, StoreError> {
        let mut images: Vec<String> = records::values(&self.connection, IMAGES, [])?;
        for source in self.list_revision_sources()? {
            if let AcquisitionState::Ready { resolved, .. } = source.state {
                images.push(resolved.image);
            }
        }
        Ok(images)
    }

    pub(crate) fn workload_launch(&self, id: RequestId) -> Result<bool, StoreError> {
        records::exists(
            &self.connection,
            "SELECT EXISTS(SELECT 1 FROM workload_launches WHERE request = ?1)",
            [id],
        )
    }

    pub fn find_workload(&self, target: impl Selector) -> Result<Workload, StoreError> {
        let target = &*target.selector();
        find(&self.connection, target)
    }

    pub fn find_workload_revision(&self, id: RevisionId) -> Result<Revision, StoreError> {
        revision(&self.connection, id)
    }

    pub fn list_workloads(&self) -> Result<Vec<Workload>, StoreError> {
        records::list(
            &self.connection,
            "SELECT record FROM workloads WHERE name IS NOT NULL ORDER BY rowid",
            [],
        )
    }

    pub fn deploy_workload(&mut self, id: RequestId, spec: Spec) -> Result<Workload, StoreError> {
        self.deploy_workload_with_source(id, spec, None)
    }

    pub(crate) fn deploy_workload_with_source(
        &mut self,
        id: RequestId,
        spec: Spec,
        source: Option<RunSource>,
    ) -> Result<Workload, StoreError> {
        let tx = self.connection.write()?;
        let workload = deploy_with_source(&tx, id, spec, source.as_ref())?;
        tx.commit()?;
        Ok(workload)
    }

    pub fn scale_workload(
        &mut self,
        target: &str,
        id: RequestId,
        replicas: u16,
    ) -> Result<Workload, StoreError> {
        let tx = self.connection.write()?;
        if let Some(old) = receipts::get::<Request>(&tx, RequestKind::Workload, id)? {
            return match old {
                Request::Scale {
                    target: original,
                    workload,
                    replicas: accepted,
                    ..
                } if accepted == replicas
                    && (target == original || target == workload.to_string()) =>
                {
                    find_by_id(&tx, workload)
                }
                _ => Err(StoreError::Conflict(
                    "workload request ID already used with different input".into(),
                )),
            };
        }

        let mut workload = find(&tx, target)?;
        scale_in_transaction(&tx, &mut workload, replicas)?;
        super::autoscale::pause(&tx, workload.id, "manual scale")?;
        receipts::insert(
            &tx,
            RequestKind::Workload,
            id,
            &Request::Scale {
                target: target.into(),
                workload: workload.id,
                replicas,
                selection: desired(&workload),
            },
        )?;
        tx.commit()?;
        Ok(workload)
    }

    pub fn rollback_workload(
        &mut self,
        target: &str,
        id: RequestId,
        selected: RevisionId,
    ) -> Result<Workload, StoreError> {
        let tx = self.connection.write()?;
        if let Some(old) = receipts::get::<Request>(&tx, RequestKind::Workload, id)? {
            return match old {
                Request::Rollback {
                    target: original,
                    workload,
                    revision,
                    ..
                } if revision == selected
                    && (target == original || target == workload.to_string()) =>
                {
                    find_by_id(&tx, workload)
                }
                _ => Err(StoreError::Conflict(
                    "workload request ID already used with different input".into(),
                )),
            };
        }

        let mut workload = find(&tx, target)?;
        let prior = revision(&tx, selected)?;
        if prior.workload != workload.id {
            return Err(StoreError::Conflict(
                "rollback revision belongs to another workload".into(),
            ));
        }

        if !matches!(
            super::workload_sources::find(&tx, prior.id)?.state,
            AcquisitionState::Ready { .. }
        ) {
            return Err(StoreError::Conflict(
                "revision has no pinned image; acquisition never completed".into(),
            ));
        }

        let mut template = prior.spec.clone();
        let mut has_mounts = !prior.mounts.is_empty();
        for replica in &workload.replicas {
            has_mounts |= !revision(&tx, replica.revision)?.mounts.is_empty();
        }

        if has_mounts {
            template.update.strategy = UpdateStrategy::StopBeforeStart;
        }

        let current = revision(&tx, workload.revision)?;
        validate_template_change(
            &tx,
            &workload,
            &current.spec,
            &template,
            workload.desired_replicas,
        )?;
        workload.generation = increment(workload.generation)?;
        workload.template_generation = increment(workload.template_generation)?;
        super::autoscale::pause(&tx, workload.id, "manual rollback")?;
        workload.revision = selected;
        workload.update = template.effective_update();
        reconcile_slots(&tx, &mut workload)?;
        start_rollout(&tx, &mut workload)?;
        save(&tx, &workload)?;
        receipts::insert(
            &tx,
            RequestKind::Workload,
            id,
            &Request::Rollback {
                target: target.into(),
                workload: workload.id,
                revision: selected,
                selection: desired(&workload),
            },
        )?;
        tx.commit()?;
        Ok(workload)
    }

    pub(crate) fn reconcile_workload(&mut self, id: WorkloadId) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut workload = find_by_id(&tx, id)?;
        if workload.state != Lifecycle::Active || workload.job.is_some() {
            return Ok(());
        }

        scaling::retire_unavailable(&tx, &mut workload)?;
        reconcile_slots(&tx, &mut workload)?;
        start_rollout(&tx, &mut workload)?;
        start_node_migration(&tx, &mut workload)?;
        save(&tx, &workload)?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn advance_rollout(
        &mut self,
        id: WorkloadId,
        replica_id: ReplicaId,
        expected: &Rollout,
        phase: UpdatePhase,
        promote: Option<InstanceId>,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut workload = find_by_id(&tx, id)?;
        if workload.state != Lifecycle::Active {
            return Ok(());
        }

        let Some(replica) = workload
            .replicas
            .iter_mut()
            .find(|replica| replica.id == replica_id)
        else {
            return Ok(());
        };
        if replica.rollout.as_ref() != Some(expected)
            || !matches!(replica.state, State::Bound { .. })
        {
            return Ok(());
        }

        if let UpdatePhase::Aborting { .. } = &phase {
            if replica.run_request == expected.selection.run_request {
                replica.generation = expected.previous_generation;
                replica.revision = expected.previous.revision;
                replica.run_request = expected.previous.run_request;
                replica.state = State::Bound {
                    instance: expected.previous_instance,
                };
            }

            if let Some(mut intent) = find_intent(&tx, expected.selection.run_request)?
                && matches!(intent.state, RunState::Pending { .. })
            {
                intent.state = RunState::Cancelled;
                save_intent(&tx, &intent)?;
            }
            if let Some(created) = created(&tx, expected.selection.run_request)?
                && created.desired != DesiredState::Absent
            {
                cleanup_request(&tx, created.id, expected.cancel_stop, OperationKind::Stop)?;
            }
        }

        if let Some(instance) = promote {
            replica.generation = expected.generation;
            replica.revision = expected.selection.revision;
            replica.run_request = expected.selection.run_request;
            replica.state = State::Bound { instance };
        }

        replica.rollout = Some(Rollout {
            phase,
            ..expected.clone()
        });
        save(&tx, &workload)?;
        tx.commit()?;
        Ok(())
    }

    pub fn remove_workload(&mut self, target: &str, id: RequestId) -> Result<Workload, StoreError> {
        let tx = self.connection.write()?;
        if let Some(old) = receipts::get::<Request>(&tx, RequestKind::Workload, id)? {
            return match old {
                Request::Remove {
                    target: original,
                    workload,
                } if target == original || target == workload.to_string() => {
                    find_by_id(&tx, workload)
                }
                _ => Err(StoreError::Conflict(
                    "workload request ID was already used for a different action or target".into(),
                )),
            };
        }

        let mut workload = find(&tx, target)?;
        super::job_groups::admit_member_removal(&tx, workload.id)?;
        if workload.state == Lifecycle::Active {
            super::jobs::deleting(&tx, &workload)?;
            super::autoscale::pause(&tx, workload.id, "declaration removal")?;
            workload.state = Lifecycle::Deleting;
            for replica in &mut workload.replicas {
                if !matches!(replica.state, State::Deleting { .. } | State::Removed) {
                    let (stop, remove) = match replica.state {
                        State::Retiring { stop, remove, .. } => (stop, remove),
                        _ => (RequestId::new(), RequestId::new()),
                    };
                    replica.state = State::Deleting { stop, remove };
                }
            }

            save(&tx, &workload)?;
        }

        for replica in &workload.replicas {
            let State::Deleting { stop, .. } = replica.state else {
                continue;
            };
            let mut launches = vec![(replica.run_request, stop)];
            if let Some(rollout) = &replica.rollout {
                launches.push((rollout.selection.run_request, rollout.cancel_stop));
                launches.push((rollout.previous.run_request, rollout.stop));
            }
            for (request, stop) in launches {
                if let Some(instance) = created(&tx, request)?
                    && instance.desired != DesiredState::Absent
                {
                    cleanup_request(&tx, instance.id, stop, OperationKind::Stop)?;
                }
                if let Some(mut intent) = find_intent(&tx, request)?
                    && matches!(intent.state, RunState::Pending { .. })
                {
                    intent.state = RunState::Cancelled;
                    save_intent(&tx, &intent)?;
                }
            }
        }

        receipts::insert(
            &tx,
            RequestKind::Workload,
            id,
            &Request::Remove {
                target: target.to_owned(),
                workload: workload.id,
            },
        )?;
        tx.commit()?;
        Ok(workload)
    }

    pub(crate) fn observe_replica(
        &mut self,
        id: WorkloadId,
        replica_id: ReplicaId,
        expected: &State,
        state: State,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut workload = find_by_id(&tx, id)?;
        if workload.state != Lifecycle::Active && state != State::Removed {
            return Ok(());
        }

        if let Some(replica) = workload
            .replicas
            .iter_mut()
            .find(|replica| replica.id == replica_id)
            && &replica.state == expected
            && replica.state != state
        {
            replica.state = state;
            replica.blocked = None;
            save(&tx, &workload)?;
        }

        tx.commit()?;
        Ok(())
    }

    pub(crate) fn block_replica(
        &mut self,
        id: WorkloadId,
        replica_id: ReplicaId,
        reason: Option<String>,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut workload = find_by_id(&tx, id)?;
        if workload.state == Lifecycle::Active
            && let Some(replica) = workload
                .replicas
                .iter_mut()
                .find(|replica| replica.id == replica_id)
            && replica.state == State::Pending
        {
            let reason = reason.map(|reason| reason::truncate(&reason));
            if replica.blocked != reason {
                replica.blocked = reason;
                save(&tx, &workload)?;
            }
        }

        tx.commit()?;
        Ok(())
    }

    pub(crate) fn finish_workload_removal(&mut self, id: WorkloadId) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut workload = find_by_id(&tx, id)?;
        if workload.state == Lifecycle::Deleting
            && workload
                .replicas
                .iter()
                .all(|replica| replica.state == State::Removed)
        {
            super::jobs::removed(&tx, &workload)?;
            workload.state = Lifecycle::Removed;
            save(&tx, &workload)?;
        }

        tx.commit()?;
        Ok(())
    }

    pub fn list_volume_workloads(&self, volume: VolumeId) -> Result<Vec<WorkloadId>, StoreError> {
        self.list_workloads()?
            .into_iter()
            .map(|workload| {
                let revisions = self.list_workload_revisions(&workload.id.to_string())?;
                Ok(revisions
                    .iter()
                    .any(|revision| revision.mounts.iter().any(|mount| mount.volume == volume))
                    .then_some(workload.id))
            })
            .collect::<Result<Vec<_>, StoreError>>()
            .map(|items| items.into_iter().flatten().collect())
    }
}

#[cfg(test)]
mod tests;
