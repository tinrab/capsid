use capsid_authority::Transaction;
use capsid_model::{
    JobRunId, ProjectId, RequestId, RevisionId, Source, Valid, VolumeMount, WorkloadId,
    access::Principal,
    run::RunSource,
    workload::{
        AcquisitionState, Kind, Lifecycle, MAX_WORKLOADS, Placement, Revision, Spec, Template,
        UpdateStrategy, Workload,
    },
};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        autoscale, autoscale_queue, bundles, egress, find_volume, job_groups, jobs, ledgers,
        private_network,
        projects::{policy, quota},
        resolve_mounts, validate_placed_mounts, workload_sources,
        workloads::{
            ControllerStore, Request, Resource, StoreError, find, find_by_id, insert, receipts,
            records, revision, save, scale_in_transaction,
            scaling::{
                desired, increment, reconcile_slots, start_rollout, validate_template_change,
            },
        },
        workspaces::declarations,
    },
    receipts::RequestKind,
};

const DECLARED_WORKLOADS: &str = "SELECT COUNT(*) FROM workloads WHERE name IS NOT NULL";

fn template_mounts(
    connection: &Connection,
    project: ProjectId,
    template: &Template,
) -> Result<Vec<VolumeMount>, StoreError> {
    let mounts = resolve_mounts(connection, project, &template.launch.mounts)?;
    let target = match &template.placement {
        Placement::Local => None,
        Placement::Cluster { .. } => match mounts.first() {
            Some(mount) => Some(
                find_volume(connection, Some(project), mount.volume.to_string())?
                    .worker
                    .ok_or_else(|| {
                        StoreError::conflict(
                            "cluster mounts require a volume on an enrolled worker",
                        )
                    })?,
            ),
            None => None,
        },
    };
    validate_placed_mounts(connection, project, &mounts, target)?;
    Ok(mounts)
}

pub(crate) fn insert_revision(
    connection: &Connection,
    project: ProjectId,
    id: RevisionId,
    workload: WorkloadId,
    template: &Template,
) -> Result<(), StoreError> {
    ledgers::check(connection, project, &template.launch.ledgers)?;
    let revision = Revision {
        workspaces: declarations::resolve(connection, project, &template.launch.workspaces)?,
        id,
        workload,
        spec: template.clone(),
        mounts: template_mounts(connection, project, template)?,
    };
    connection.execute(
        "INSERT INTO workload_revisions (id, workload, record) VALUES (?1, ?2, ?3)",
        params![revision.id, revision.workload, records::encode(&revision)?],
    )?;
    workload_sources::insert(connection, revision.id)?;
    Ok(())
}

fn replayed_deployment(
    connection: &Connection,
    project: ProjectId,
    id: RequestId,
    spec: &Spec,
) -> Result<Option<Workload>, StoreError> {
    receipts::replay(
        connection,
        Some(project),
        RequestKind::Workload,
        id,
        |old: Request| match old {
            Request::Deploy {
                spec: original,
                workload,
                ..
            } if original.as_ref() == spec => Some(workload),
            _ => None,
        },
    )?
    .map(|workload| find_by_id(connection, workload))
    .transpose()
}

fn replayed_scale(
    connection: &Connection,
    project: Option<ProjectId>,
    target: &str,
    id: RequestId,
    replicas: u16,
) -> Result<Option<Workload>, StoreError> {
    receipts::replay(
        connection,
        project,
        RequestKind::Workload,
        id,
        |old: Request| match old {
            Request::Scale {
                target: original,
                workload,
                replicas: accepted,
                ..
            } if accepted == replicas && (target == original || target == workload.to_string()) => {
                Some(workload)
            }
            _ => None,
        },
    )?
    .map(|workload| find_by_id(connection, workload))
    .transpose()
}

fn replayed_rollback(
    connection: &Connection,
    project: Option<ProjectId>,
    target: &str,
    id: RequestId,
    selected: RevisionId,
) -> Result<Option<Workload>, StoreError> {
    receipts::replay(
        connection,
        project,
        RequestKind::Workload,
        id,
        |old: Request| match old {
            Request::Rollback {
                target: original,
                workload,
                revision,
                ..
            } if revision == selected && (target == original || target == workload.to_string()) => {
                Some(workload)
            }
            _ => None,
        },
    )?
    .map(|workload| find_by_id(connection, workload))
    .transpose()
}

fn admit_deployment(
    tx: &Transaction<'_>,
    project: ProjectId,
    spec: &Spec,
    source: Option<&RunSource>,
) -> Result<(), StoreError> {
    egress::validate_selection(tx, project, spec.template.launch.egress)?;
    policy::check(tx, project, &spec.template.launch)?;
    bundles::check(tx, project, &spec.template.launch.bundles)?;
    if spec.template.events {
        ledgers::ensure_events(tx, project, &ledgers::events_name(&spec.template.name))?;
    }

    if matches!(spec.template.launch.source, Source::Template(_)) && source.is_none() {
        return Err(StoreError::conflict(
            "template workloads require source resolution before acceptance",
        ));
    }

    private_network::validate_attachment(tx, project, spec.template.launch.private_network.as_ref())
}

fn redeclare(
    tx: &Transaction<'_>,
    mut workload: Workload,
    spec: &Spec,
) -> Result<Workload, StoreError> {
    if job_groups::membership(tx, workload.id)?.is_some() {
        return Err(StoreError::conflict(
            "group members are immutable; replay their accepted submission or use workload retry",
        ));
    }

    if workload.state != Lifecycle::Active {
        return Err(StoreError::conflict("workload removal is in progress"));
    }

    let replicas =
        autoscale::configured_count(tx, &workload, spec.autoscale.as_ref(), spec.replicas)?;
    let current = revision(tx, workload.revision)?;
    if workload.desired_replicas != replicas
        && !workload.managed_publications()
        && !current.spec.launch.published_ports.is_empty()
    {
        return Err(StoreError::conflict(
            "job publications are owned by each run; remove and redeploy to scale",
        ));
    }

    if current.spec != spec.template {
        autoscale_queue::supersede(tx, workload.id, "template updated")?;
        validate_template_change(tx, &workload, &current.spec, &spec.template, replicas)?;
        let next = RevisionId::new();
        insert_revision(tx, workload.project, next, workload.id, &spec.template)?;
        workload.revision = next;
        workload.template_generation = increment(workload.template_generation)?;
        workload.generation = increment(workload.generation)?;
        workload.update = spec.template.effective_update();
    } else if workload.desired_replicas != replicas || workload.failover != spec.failover {
        workload.generation = increment(workload.generation)?;
    }

    workload.desired_replicas = replicas;
    workload.failover = spec.failover;
    Ok(workload)
}

fn declare(
    tx: &Transaction<'_>,
    project: ProjectId,
    spec: &Spec,
    created_by: Option<Principal>,
) -> Result<Workload, StoreError> {
    records::ensure_capacity(
        tx,
        DECLARED_WORKLOADS,
        [],
        MAX_WORKLOADS as u64,
        StoreError::busy("local workload capacity is full"),
    )?;
    let workload = Workload {
        created_by,
        project,
        failover: spec.failover,
        generation: 1,
        template_generation: 1,
        update: spec.template.effective_update(),
        id: WorkloadId::new(),
        name: spec.template.name.clone(),
        revision: RevisionId::new(),
        state: Lifecycle::Active,
        job: (spec.template.kind == Kind::Job).then(JobRunId::new),
        schedule: None,
        replicas: Vec::new(),
        desired_replicas: spec.replicas,
    };
    insert(tx, &workload)?;
    insert_revision(tx, project, workload.revision, workload.id, &spec.template)?;
    jobs::insert_initial(tx, &workload)?;
    Ok(workload)
}

fn accept_source(
    tx: &Transaction<'_>,
    workload: &Workload,
    source: &RunSource,
) -> Result<(), StoreError> {
    let revision = revision(tx, workload.revision)?;
    if workload_sources::find(tx, workload.revision)?.state == AcquisitionState::Deferred {
        workload_sources::accept_template(tx, &revision, source)?;
    }
    Ok(())
}

pub fn deploy_with_source(
    tx: &Transaction<'_>,
    project: ProjectId,
    id: RequestId,
    spec: Valid<Spec>,
    source: Option<&RunSource>,
    created_by: Option<Principal>,
) -> Result<Workload, StoreError> {
    let spec = spec.into_inner();
    if let Some(workload) = replayed_deployment(tx, project, id, &spec)? {
        return Ok(workload);
    }

    admit_deployment(tx, project, &spec, source)?;
    let mut workload = match find(tx, Some(project), &spec.template.name) {
        Ok(old) => redeclare(tx, old, &spec)?,
        Err(StoreError::NotFound {
            resource: Resource::Workload,
            ..
        }) => declare(tx, project, &spec, created_by)?,
        Err(error) => return Err(error),
    };
    if let Some(source) = source {
        accept_source(tx, &workload, source)?;
    }

    if autoscale::configure(tx, &workload, spec.autoscale.as_ref())? {
        workload.generation = increment(workload.generation)?;
    }

    reconcile_slots(tx, &mut workload)?;
    start_rollout(tx, &mut workload)?;
    save(tx, &workload)?;
    receipts::insert(
        tx,
        Some(project),
        RequestKind::Workload,
        id,
        &Request::Deploy {
            spec: Box::new(spec),
            workload: workload.id,
            selection: desired(&workload),
            job: workload.job,
        },
    )?;
    Ok(workload)
}

fn rollback_template(
    tx: &Transaction<'_>,
    workload: &Workload,
    prior: &Revision,
) -> Result<Template, StoreError> {
    if prior.workload != workload.id {
        return Err(StoreError::conflict(
            "rollback revision belongs to another workload",
        ));
    }

    if !matches!(
        workload_sources::find(tx, prior.id)?.state,
        AcquisitionState::Ready { .. }
    ) {
        return Err(StoreError::conflict(
            "revision has no pinned image; acquisition never completed",
        ));
    }

    let mut template = prior.spec.clone();
    let mut has_mounts = !prior.mounts.is_empty();
    for replica in &workload.replicas {
        has_mounts |= !revision(tx, replica.revision)?.mounts.is_empty();
    }

    if has_mounts {
        template.update.strategy = UpdateStrategy::StopBeforeStart;
    }
    Ok(template)
}

impl ControllerStore {
    pub fn replay_deploy_workload(
        &self,
        id: RequestId,
        spec: &Spec,
    ) -> Result<Option<Workload>, StoreError> {
        replayed_deployment(&self.connection, self.project(), id, spec)
    }

    pub fn deploy_workload(
        &mut self,
        id: RequestId,
        spec: Valid<Spec>,
    ) -> Result<Workload, StoreError> {
        self.deploy_workload_with_source(id, spec, None)
    }

    pub fn deploy_workload_with_source(
        &mut self,
        id: RequestId,
        spec: Valid<Spec>,
        source: Option<RunSource>,
    ) -> Result<Workload, StoreError> {
        let project = self.scope.unwrap_or(ProjectId::DEFAULT);
        let tx = self.connection.write()?;
        if replayed_deployment(&tx, project, id, &spec)?.is_none() {
            let before = match find(&tx, Some(project), &spec.template.name) {
                Ok(old) => old.desired_replicas,
                Err(StoreError::NotFound { .. }) => 0,
                Err(error) => return Err(error),
            };
            let added = spec.replicas.saturating_sub(before);
            quota::admit(&tx, project, &quota::replicas(&spec.template.launch, added))?;
        }

        let workload =
            deploy_with_source(&tx, project, id, spec, source.as_ref(), self.actor.clone())?;
        tx.commit()?;
        Ok(workload)
    }

    pub fn replay_scale_workload(
        &self,
        target: &str,
        id: RequestId,
        replicas: u16,
    ) -> Result<Option<Workload>, StoreError> {
        replayed_scale(&self.connection, self.scope, target, id, replicas)
    }

    pub fn scale_workload(
        &mut self,
        target: &str,
        id: RequestId,
        replicas: u16,
    ) -> Result<Workload, StoreError> {
        let tx = self.connection.write()?;
        if let Some(workload) = replayed_scale(&tx, self.scope, target, id, replicas)? {
            return Ok(workload);
        }

        let mut workload = find(&tx, self.scope, target)?;
        let added = replicas.saturating_sub(workload.desired_replicas);
        let template = revision(&tx, workload.revision)?;
        quota::admit(
            &tx,
            workload.project,
            &quota::replicas(&template.spec.launch, added),
        )?;
        scale_in_transaction(&tx, &mut workload, replicas)?;
        autoscale::pause(&tx, workload.id, "manual scale")?;
        receipts::insert(
            &tx,
            self.scope,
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
        if let Some(workload) = replayed_rollback(&tx, self.scope, target, id, selected)? {
            return Ok(workload);
        }

        let mut workload = find(&tx, self.scope, target)?;
        let prior = revision(&tx, selected)?;
        let template = rollback_template(&tx, &workload, &prior)?;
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
        autoscale::pause(&tx, workload.id, "manual rollback")?;
        workload.revision = selected;
        workload.update = template.effective_update();
        reconcile_slots(&tx, &mut workload)?;
        start_rollout(&tx, &mut workload)?;
        save(&tx, &workload)?;
        receipts::insert(
            &tx,
            self.scope,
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
}
