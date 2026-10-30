//! Declaration transactions share the controller's existing single writer.

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    ControllerStore, Resource, StoreError, find_intent,
    ledgers::{ensure_events, events_name, record_event},
    resolve_mounts, save_intent,
};
mod scaling;
use scaling::{
    desired, increment, reconcile_slots, start_rollout, validate_count, validate_template_change,
};

use crate::{
    domain::{InstanceId, RequestId, RevisionId, VolumeId, WorkloadId},
    workload::{
        DesiredSelection, Lifecycle, Replica, Revision, Rollout, Selection, Spec, State,
        UpdatePhase, UpdateStrategy, Workload,
    },
};

fn template_mounts(
    connection: &Connection,
    template: &crate::workload::Template,
) -> Result<Vec<crate::volume::Mount>, StoreError> {
    let mounts = resolve_mounts(connection, &template.mounts)?;
    let target = match &template.placement {
        crate::workload::Placement::Local => None,
        crate::workload::Placement::Cluster { .. } => {
            if let Some(mount) = mounts.first() {
                Some(
                    super::find_volume(connection, &mount.volume.to_string())?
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
    super::validate_mounts(connection, &mounts, target)?;
    Ok(mounts)
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(super) enum Request {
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
        job: Option<crate::domain::JobRunId>,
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
        action: crate::autoscale::Action,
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
        job: crate::domain::JobRunId,
        allow_unknown: bool,
    },
}

pub(super) fn find(connection: &Connection, target: &str) -> Result<Workload, StoreError> {
    let query = if target.parse::<WorkloadId>().is_ok() {
        "SELECT record FROM workloads WHERE id=?1"
    } else {
        "SELECT record FROM workloads WHERE name=?1"
    };
    let record = connection
        .query_row(query, [target], |row| row.get::<_, String>(0))
        .optional()?
        .ok_or_else(|| StoreError::not_found(Resource::Workload, target.to_owned()))?;
    Ok(serde_json::from_str(&record)?)
}

pub(super) fn revision(connection: &Connection, id: RevisionId) -> Result<Revision, StoreError> {
    let record: String = connection
        .query_row(
            "SELECT record FROM workload_revisions WHERE id=?1",
            [id.to_string()],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| StoreError::Conflict(format!("workload revision not found: {id}")))?;
    Ok(serde_json::from_str(&record)?)
}

pub(super) fn request(
    connection: &Connection,
    id: RequestId,
) -> Result<Option<Request>, StoreError> {
    connection
        .query_row(
            "SELECT record FROM requests WHERE kind='workload' AND request=?1",
            [id.to_string()],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|record| serde_json::from_str(&record).map_err(StoreError::from))
        .transpose()
}

pub(super) fn save(connection: &Connection, workload: &Workload) -> Result<(), StoreError> {
    let old: Option<Workload> = connection
        .query_row(
            "SELECT record FROM workloads WHERE id=?1",
            [workload.id.to_string()],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|record| serde_json::from_str(&record))
        .transpose()?;
    connection.execute(
        "UPDATE workloads SET name=?1,record=?2 WHERE id=?3",
        params![
            (workload.state != Lifecycle::Removed).then_some(&workload.name),
            serde_json::to_string(workload)?,
            workload.id.to_string(),
        ],
    )?;
    if let Some(old) = old {
        record_changes(connection, &old, workload)?;
    }
    Ok(())
}

/// Record what changed in the workload's events ledger, in the same
/// transaction, when its current revision asks for events.
fn record_changes(
    connection: &Connection,
    old: &Workload,
    new: &Workload,
) -> Result<(), StoreError> {
    let enabled: Option<bool> = connection
        .query_row(
            "SELECT json_extract(record,'$.spec.events') FROM workload_revisions WHERE id=?1",
            [new.revision.to_string()],
            |row| row.get(0),
        )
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

pub(super) fn owner(
    connection: &Connection,
    instance: InstanceId,
) -> Result<Option<Workload>, StoreError> {
    connection
        .query_row(
            "SELECT w.record FROM workloads w JOIN workload_launches l ON l.workload=w.id
         JOIN instances i ON i.creation_request=l.request WHERE i.id=?1",
            [instance.to_string()],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|record| serde_json::from_str(&record).map_err(StoreError::from))
        .transpose()
}

pub(crate) fn publisher(
    connection: &Connection,
    request: RequestId,
) -> Result<Option<WorkloadId>, StoreError> {
    let record = connection.query_row("SELECT w.record FROM workloads w JOIN workload_launches l ON l.workload=w.id WHERE l.request=?1",
        [request.to_string()], |row| row.get::<_,String>(0)).optional()?;
    record
        .map(|record| {
            serde_json::from_str::<Workload>(&record)
                .map(|workload| workload.managed_publications().then_some(workload.id))
                .map_err(StoreError::from)
        })
        .unwrap_or(Ok(None))
}

fn insert_revision(connection: &Connection, revision: &Revision) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO workload_revisions(id,workload,record) VALUES(?1,?2,?3)",
        params![
            revision.id.to_string(),
            revision.workload.to_string(),
            serde_json::to_string(revision)?
        ],
    )?;
    super::workload_sources::insert(connection, revision.id)?;
    Ok(())
}

/// A cancelled or retired replica cannot acquire a new instance through a stale caller.
pub(super) fn launch_allowed(
    connection: &Connection,
    request: RequestId,
) -> Result<bool, StoreError> {
    let record: Option<String> = connection.query_row(
        "SELECT w.record FROM workloads w JOIN workload_launches l ON l.workload=w.id WHERE l.request=?1",
        [request.to_string()], |row| row.get(0),
    ).optional()?;
    let Some(record) = record else {
        return Ok(true);
    };
    let workload: Workload = serde_json::from_str(&record)?;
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

pub(super) fn created(
    connection: &Connection,
    request: RequestId,
) -> Result<Option<crate::domain::Instance>, StoreError> {
    let record: Option<String> = connection
        .query_row(
            "SELECT record FROM instances WHERE creation_request=?1",
            [request.to_string()],
            |row| row.get(0),
        )
        .optional()?;
    record
        .map(|record| serde_json::from_str(&record).map_err(StoreError::from))
        .transpose()
}

fn insert_launch(
    connection: &Connection,
    workload: WorkloadId,
    selected: &Selection,
) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO workload_launches(request,workload,revision) VALUES(?1,?2,?3)",
        params![
            selected.run_request.to_string(),
            workload.to_string(),
            selected.revision.to_string()
        ],
    )?;
    Ok(())
}

fn begin_rollout(
    connection: &Connection,
    workload: &mut Workload,
    replica_id: crate::domain::ReplicaId,
    selected: Selection,
    settings: crate::workload::UpdateSettings,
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
    if !matches!(
        definition.spec.placement,
        crate::workload::Placement::Cluster { .. }
    ) || definition.spec.has_exclusive_storage()
        || !workload.managed_publications() && !definition.spec.publish.is_empty()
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
        let instance = super::find_instance(connection, instance)?;
        let Some(node) = instance.worker else {
            continue;
        };
        let Some(cause) = super::drain::draining(connection, node)? else {
            continue;
        };
        let Some(policy) = super::drain::policy(connection, node)? else {
            continue;
        };
        if matches!(policy.mode,crate::drain::Mode::Draining{deadline_ms} if now>=deadline_ms)
            || instance.desired != crate::domain::DesiredState::Running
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

fn manual_stop(
    connection: &Connection,
    instance: &crate::domain::Instance,
) -> Result<bool, StoreError> {
    let record: String = connection.query_row(
        "SELECT record FROM operations WHERE id=?1",
        [instance.operation.to_string()],
        |row| row.get(0),
    )?;
    let operation: crate::domain::Operation = serde_json::from_str(&record)?;
    Ok(operation.source.is_operator()
        && matches!(
            operation.action,
            crate::domain::OperationKind::Stop | crate::domain::OperationKind::Remove
        ))
}

fn cleanup_request(
    connection: &rusqlite::Transaction<'_>,
    instance: InstanceId,
    request: RequestId,
    action: crate::domain::OperationKind,
) -> Result<crate::domain::Operation, StoreError> {
    let old: Option<String> = connection
        .query_row(
            "SELECT record FROM operations WHERE request=?1",
            [request.to_string()],
            |row| row.get(0),
        )
        .optional()?;
    let operator = old
        .map(|record| serde_json::from_str::<crate::domain::Operation>(&record))
        .transpose()?
        .is_some_and(|operation| operation.source.is_operator());
    super::request_in_transaction(
        connection,
        instance,
        request,
        action,
        if operator {
            crate::restart::Origin::Operator
        } else {
            crate::restart::Origin::Rollout
        },
    )
}

pub(super) fn deploy_with_source(
    tx: &rusqlite::Transaction<'_>,
    id: RequestId,
    spec: Spec,
    source: Option<&crate::domain::RunSource>,
) -> Result<Workload, StoreError> {
    spec.validate()
        .map_err(|error| StoreError::Conflict(error.to_string()))?;
    if let Some(old) = request(tx, id)? {
        return match old {
            Request::Deploy {
                spec: original,
                workload,
                ..
            } if *original == spec => find(tx, &workload.to_string()),
            _ => Err(StoreError::Conflict(
                "workload request ID was already used with different input".into(),
            )),
        };
    }
    let declared = spec.clone();
    super::egress::validate_selection(tx, spec.egress)?;
    if spec.events {
        ensure_events(tx, &events_name(&spec.name))?;
    }
    if matches!(spec.source, crate::workload::Source::Template(_)) && source.is_none() {
        return Err(StoreError::Conflict(
            "template workloads require source resolution before acceptance".into(),
        ));
    }
    let mut spec = spec;
    super::private_network::validate_attachment(tx, spec.private_network.as_ref())?;
    let mut workload = match find(tx, &spec.name) {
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
                && !current.spec.publish.is_empty()
            {
                return Err(StoreError::Conflict(
                    "job publications are owned by each run; remove and redeploy to scale".into(),
                ));
            }
            if current.spec != spec.template {
                super::autoscale_queue::supersede(tx, old.id, "template updated")?;
                validate_template_change(tx, &old, &current.spec, &spec.template, spec.replicas)?;
                super::ledgers::check(tx, &spec.template.ledgers)?;
                let next = Revision {
                    workspaces: super::workspaces::declarations::resolve(
                        tx,
                        &spec.template.workspaces,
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
                old.update = spec.effective_update();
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
            let count: i64 = tx.query_row(
                "SELECT COUNT(*) FROM workloads WHERE name IS NOT NULL",
                [],
                |row| row.get(0),
            )?;
            if count >= crate::workload::MAX_WORKLOADS as i64 {
                return Err(StoreError::Busy("local workload capacity is full"));
            }
            let workload = Workload {
                failover: spec.failover,
                generation: 1,
                template_generation: 1,
                update: spec.effective_update(),
                id: WorkloadId::new(),
                name: spec.name.clone(),
                revision: RevisionId::new(),
                state: Lifecycle::Active,
                job: (spec.kind == crate::workload::Kind::Job).then(crate::domain::JobRunId::new),
                replicas: Vec::new(),
                desired_replicas: spec.replicas,
            };
            tx.execute(
                "INSERT INTO workloads(id,name,record) VALUES(?1,?2,?3)",
                params![
                    workload.id.to_string(),
                    workload.name,
                    serde_json::to_string(&workload)?
                ],
            )?;
            super::ledgers::check(tx, &spec.template.ledgers)?;
            insert_revision(
                tx,
                &Revision {
                    workspaces: super::workspaces::declarations::resolve(
                        tx,
                        &spec.template.workspaces,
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
        let current = super::workload_sources::read(tx, workload.revision)?;
        if current.state == crate::workload::AcquisitionState::Deferred {
            super::workload_sources::accept_template(tx, &revision, source)?;
        }
    }
    if super::autoscale::configure(tx, &workload, declared.autoscale.as_ref())? {
        workload.generation = increment(workload.generation)?;
    }
    reconcile_slots(tx, &mut workload)?;
    start_rollout(tx, &mut workload)?;
    save(tx, &workload)?;
    tx.execute(
        "INSERT INTO requests(kind,request,record) VALUES('workload',?1,?2)",
        params![
            id.to_string(),
            serde_json::to_string(&Request::Deploy {
                spec: Box::new(declared),
                workload: workload.id,
                selection: desired(&workload),
                job: workload.job
            })?
        ],
    )?;
    Ok(workload)
}

pub(super) fn retire_selected(
    connection: &rusqlite::Transaction<'_>,
    workload: &mut Workload,
    target: &crate::workload::PublicationTarget,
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
    let instance = super::find_instance(connection, target.instance)?;
    if instance.attempt != target.attempt
        || instance.desired != crate::domain::DesiredState::Running
    {
        return Err(StoreError::Conflict(
            "selected idle attempt is no longer current".into(),
        ));
    }
    scaling::retire(connection, replica, workload.update.drain_timeout_ms)
}

/// Shared count mutation; callers own authorization, durable receipts, and policy ownership.
pub(super) fn scale_in_transaction(
    connection: &rusqlite::Transaction<'_>,
    workload: &mut Workload,
    replicas: u16,
) -> Result<(), StoreError> {
    if workload.state != Lifecycle::Active || workload.job.is_some() {
        return Err(StoreError::Conflict(
            "only active services can scale; finite jobs use explicit retry".into(),
        ));
    }
    let template = revision(connection, workload.revision)?;
    validate_count(replicas, template.spec.has_exclusive_storage())?;
    if workload.desired_replicas != replicas {
        workload.generation = increment(workload.generation)?;
    }
    workload.desired_replicas = replicas;
    reconcile_slots(connection, workload)?;
    start_rollout(connection, workload)?;
    save(connection, workload)?;
    Ok(())
}

impl ControllerStore {
    pub(crate) fn manually_stopped(
        &self,
        instance: &crate::domain::Instance,
    ) -> Result<bool, StoreError> {
        manual_stop(&self.connection, instance)
    }

    /// Controller-owned cleanup, including receipts from older delegated removal.
    pub(crate) fn service_request(
        &mut self,
        instance: InstanceId,
        request: RequestId,
        action: crate::domain::OperationKind,
    ) -> Result<crate::domain::Operation, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let operation = cleanup_request(&tx, instance, request, action)?;
        tx.commit()?;
        Ok(operation)
    }
    /// Memory reserved until every declared service publisher has terminated.
    pub(crate) fn publication_memory_mib(&self) -> Result<u64, StoreError> {
        let count: u32 = self.connection.query_row("SELECT COUNT(*) FROM workloads w JOIN workload_revisions r ON r.id=json_extract(w.record,'$.revision') WHERE w.name IS NOT NULL AND json_extract(w.record,'$.job') IS NULL AND json_array_length(json_extract(r.record,'$.spec.publish'))>0", [], |row| row.get(0))?;
        let mut query = self.connection.prepare("SELECT r.record FROM workloads w JOIN workload_revisions r ON r.id=json_extract(w.record,'$.revision') WHERE w.name IS NOT NULL AND json_extract(w.record,'$.job') IS NULL AND json_array_length(json_extract(r.record,'$.spec.publish'))>0")?;
        let mut additional = 0;
        for record in query.query_map([], |row| row.get::<_, String>(0))? {
            let revision: Revision = serde_json::from_str(&record?)?;
            additional += revision
                .spec
                .http
                .as_ref()
                .map_or(0, crate::workload::Http::memory_mib);
        }
        Ok(u64::from(count) * crate::publication::RESERVATION_MIB + additional)
    }

    /// Resolve an accepted deployment before resource admission, including removed receipts.
    pub(crate) fn workload_deployment(
        &self,
        id: RequestId,
        spec: &Spec,
    ) -> Result<Option<Workload>, StoreError> {
        match request(&self.connection, id)? {
            Some(Request::Deploy {
                spec: original,
                workload,
                ..
            }) if original.as_ref() == spec => {
                find(&self.connection, &workload.to_string()).map(Some)
            }
            Some(_) => Err(StoreError::Conflict(
                "workload request ID was already used with different input".into(),
            )),
            None => Ok(None),
        }
    }
    /// Original desired selection, never a request to reapply its historical count.
    pub(crate) fn workload_selection(
        &self,
        id: RequestId,
    ) -> Result<Option<DesiredSelection>, StoreError> {
        Ok(match request(&self.connection, id)? {
            Some(
                Request::Deploy { selection, .. }
                | Request::Rollback { selection, .. }
                | Request::Scale { selection, .. }
                | Request::AutomaticScale { selection, .. },
            ) => Some(selection),
            _ => None,
        })
    }

    /// Resolve a scale receipt before checking current publisher capabilities or name ownership.
    pub(crate) fn workload_scaling(
        &self,
        target: &str,
        id: RequestId,
        replicas: u16,
    ) -> Result<Option<Workload>, StoreError> {
        match request(&self.connection, id)? {
            Some(Request::Scale {
                target: original,
                workload,
                replicas: accepted,
                ..
            }) if accepted == replicas
                && (target == original || target == workload.to_string()) =>
            {
                find(&self.connection, &workload.to_string()).map(Some)
            }
            Some(_) => Err(StoreError::Conflict(
                "workload request ID already used with different input".into(),
            )),
            None => Ok(None),
        }
    }

    /// Immutable history, including failed revision inputs.
    pub fn workload_revisions(&self, target: &str) -> Result<Vec<Revision>, StoreError> {
        let workload = find(&self.connection, target)?;
        let mut query = self
            .connection
            .prepare("SELECT record FROM workload_revisions WHERE workload=?1 ORDER BY rowid")?;
        query
            .query_map([workload.id.to_string()], |row| row.get::<_, String>(0))?
            .map(|record| serde_json::from_str(&record?).map_err(StoreError::from))
            .collect()
    }

    /// Include historical launches whose execution or disk cleanup still owns resources.
    pub(crate) fn workload_instances(
        &self,
        id: WorkloadId,
    ) -> Result<Vec<crate::domain::Instance>, StoreError> {
        self.connection.prepare("SELECT i.record FROM workload_launches l JOIN instances i ON i.creation_request=l.request WHERE l.workload=?1 AND json_extract(i.record,'$.observed.kind')<>'removed' ORDER BY i.id")?
            .query_map([id.to_string()], |row| row.get::<_, String>(0))?
            .map(|record| Ok(serde_json::from_str(&record?)?)).collect()
    }

    /// Prepared images retained by revisions eligible for pinned rollback.
    pub(crate) fn workload_images(&self) -> Result<Vec<String>, StoreError> {
        let mut query = self.connection.prepare("SELECT DISTINCT json_extract(i.record,'$.spec.image') FROM instances i JOIN workload_launches l ON l.request=i.creation_request JOIN workloads w ON w.id=l.workload WHERE w.name IS NOT NULL")?;
        let mut images = query
            .query_map([], |row| row.get(0))?
            .collect::<Result<Vec<String>, _>>()?;
        for source in self.revision_sources()? {
            if let crate::workload::AcquisitionState::Ready { resolved, .. } = source.state {
                images.push(resolved.image);
            }
        }
        Ok(images)
    }

    /// A declaration retains creation authority for all its launch requests.
    pub(crate) fn workload_launch(&self, id: RequestId) -> Result<bool, StoreError> {
        Ok(self
            .connection
            .query_row(
                "SELECT 1 FROM workload_launches WHERE request=?1",
                [id.to_string()],
                |_| Ok(()),
            )
            .optional()?
            .is_some())
    }
    /// Resolve a declaration by its active name or immutable identity.
    pub fn workload(&self, target: &str) -> Result<Workload, StoreError> {
        find(&self.connection, target)
    }

    /// Read the immutable definition and original launch identity.
    pub fn workload_revision(&self, id: RevisionId) -> Result<Revision, StoreError> {
        revision(&self.connection, id)
    }

    /// List active declarations, including failed and deleting declarations.
    pub fn workloads(&self) -> Result<Vec<Workload>, StoreError> {
        let mut statement = self
            .connection
            .prepare("SELECT record FROM workloads WHERE name IS NOT NULL ORDER BY rowid")?;
        statement
            .query_map([], |row| row.get::<_, String>(0))?
            .map(|row| serde_json::from_str(&row?).map_err(StoreError::from))
            .collect()
    }

    /// Persist desired template, count, uniform launch identities, and receipt together.
    pub fn deploy_workload(&mut self, id: RequestId, spec: Spec) -> Result<Workload, StoreError> {
        self.deploy_workload_with_source(id, spec, None)
    }

    /// Accept a preflighted immutable filesystem source with its declaration.
    pub(crate) fn deploy_workload_with_source(
        &mut self,
        id: RequestId,
        spec: Spec,
        source: Option<crate::domain::RunSource>,
    ) -> Result<Workload, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let workload = deploy_with_source(&tx, id, spec, source.as_ref())?;
        tx.commit()?;
        Ok(workload)
    }

    /// A count change never changes the template operation or reasserts an old receipt.
    pub fn scale_workload(
        &mut self,
        target: &str,
        id: RequestId,
        replicas: u16,
    ) -> Result<Workload, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old) = request(&tx, id)? {
            return match old {
                Request::Scale {
                    target: original,
                    workload,
                    replicas: accepted,
                    ..
                } if accepted == replicas
                    && (target == original || target == workload.to_string()) =>
                {
                    find(&tx, &workload.to_string())
                }
                _ => Err(StoreError::Conflict(
                    "workload request ID already used with different input".into(),
                )),
            };
        }
        let mut workload = find(&tx, target)?;
        scale_in_transaction(&tx, &mut workload, replicas)?;
        super::autoscale::pause(&tx, workload.id, "manual scale")?;
        tx.execute(
            "INSERT INTO requests(kind,request,record) VALUES('workload',?1,?2)",
            params![
                id.to_string(),
                serde_json::to_string(&Request::Scale {
                    target: target.into(),
                    workload: workload.id,
                    replicas,
                    selection: desired(&workload)
                })?
            ],
        )?;
        tx.commit()?;
        Ok(workload)
    }

    /// Select a pinned template with fresh launches while retaining the desired count.
    pub fn rollback_workload(
        &mut self,
        target: &str,
        id: RequestId,
        selected: RevisionId,
    ) -> Result<Workload, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old) = request(&tx, id)? {
            return match old {
                Request::Rollback {
                    target: original,
                    workload,
                    revision,
                    ..
                } if revision == selected
                    && (target == original || target == workload.to_string()) =>
                {
                    find(&tx, &workload.to_string())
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
            super::workload_sources::read(&tx, prior.id)?.state,
            crate::workload::AcquisitionState::Ready { .. }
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
        tx.execute(
            "INSERT INTO requests(kind,request,record) VALUES('workload',?1,?2)",
            params![
                id.to_string(),
                serde_json::to_string(&Request::Rollback {
                    target: target.into(),
                    workload: workload.id,
                    revision: selected,
                    selection: desired(&workload)
                })?
            ],
        )?;
        tx.commit()?;
        Ok(workload)
    }

    /// Start at most one replacement across the service after count cleanup converges.
    pub(crate) fn reconcile_workload(&mut self, id: WorkloadId) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut workload = find(&tx, &id.to_string())?;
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

    /// Persist one transition only while this rollout still owns the declaration.
    pub(crate) fn advance_rollout(
        &mut self,
        id: WorkloadId,
        replica_id: crate::domain::ReplicaId,
        expected: &Rollout,
        phase: UpdatePhase,
        promote: Option<InstanceId>,
    ) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut workload = find(&tx, &id.to_string())?;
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
                && matches!(intent.state, crate::domain::RunState::Pending { .. })
            {
                intent.state = crate::domain::RunState::Cancelled;
                save_intent(&tx, &intent)?;
            }
            if let Some(created) = created(&tx, expected.selection.run_request)?
                && created.desired != crate::domain::DesiredState::Absent
            {
                cleanup_request(
                    &tx,
                    created.id,
                    expected.cancel_stop,
                    crate::domain::OperationKind::Stop,
                )?;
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

    /// Record removal before cancelling acquisition or issuing child stop/remove.
    pub fn remove_workload(&mut self, target: &str, id: RequestId) -> Result<Workload, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old) = request(&tx, id)? {
            return match old {
                Request::Remove {
                    target: original,
                    workload,
                } if target == original || target == workload.to_string() => {
                    find(&tx, &workload.to_string())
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
                    && instance.desired != crate::domain::DesiredState::Absent
                {
                    cleanup_request(&tx, instance.id, stop, crate::domain::OperationKind::Stop)?;
                }
                if let Some(mut intent) = find_intent(&tx, request)?
                    && matches!(intent.state, crate::domain::RunState::Pending { .. })
                {
                    intent.state = crate::domain::RunState::Cancelled;
                    save_intent(&tx, &intent)?;
                }
            }
        }
        tx.execute(
            "INSERT INTO requests(kind,request,record) VALUES('workload',?1,?2)",
            params![
                id.to_string(),
                serde_json::to_string(&Request::Remove {
                    target: target.to_owned(),
                    workload: workload.id
                })?
            ],
        )?;
        tx.commit()?;
        Ok(workload)
    }

    /// Compare and update only the selected replica, preserving sibling state.
    pub(crate) fn observe_replica(
        &mut self,
        id: WorkloadId,
        replica_id: crate::domain::ReplicaId,
        expected: &State,
        state: State,
    ) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut workload = find(&tx, &id.to_string())?;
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

    /// Preserve a bounded, inspectable admission wait without failing the incarnation.
    pub(crate) fn block_replica(
        &mut self,
        id: WorkloadId,
        replica_id: crate::domain::ReplicaId,
        reason: Option<String>,
    ) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut workload = find(&tx, &id.to_string())?;
        if workload.state == Lifecycle::Active
            && let Some(replica) = workload
                .replicas
                .iter_mut()
                .find(|replica| replica.id == replica_id)
            && replica.state == State::Pending
        {
            let reason = reason.map(|reason| reason.chars().take(8192).collect());
            if replica.blocked != reason {
                replica.blocked = reason;
                save(&tx, &workload)?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Release a declaration name only after all replicas have finished removal.
    pub(crate) fn finish_workload_removal(&mut self, id: WorkloadId) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut workload = find(&tx, &id.to_string())?;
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

    /// Declaration pins protect volumes before acquisition admission and after failure.
    pub fn volume_workloads(&self, volume: VolumeId) -> Result<Vec<WorkloadId>, StoreError> {
        self.workloads()?
            .into_iter()
            .map(|workload| {
                let revisions = self.workload_revisions(&workload.id.to_string())?;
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
