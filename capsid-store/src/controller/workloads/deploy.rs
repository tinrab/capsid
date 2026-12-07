use capsid_authority::Transaction;
use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    JobRunId, ProjectId, RequestId, RevisionId, Source, Valid, VolumeMount, WorkloadId,
    access::Principal,
    profile::Ceiling,
    project::Limit,
    run::RunSource,
    time::UnixMillis,
    workload::{
        AcquisitionState, Kind, Lifecycle, Placement, Revision, Spec, Template, UpdateStrategy,
        Workload,
    },
};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore, autoscale, autoscale_queue, bundles, egress, job_groups, jobs, ledgers,
        private_network,
        projects::{self, policy, quota},
        volumes::{find_volume, resolve_mounts, validate_placed_mounts},
        workload_sources,
        workloads::{
            Request, find, find_by_id, insert, revision, scale_in_transaction,
            scaling::{
                desired, increment, reconcile_slots, start_rollout, validate_template_change,
            },
            update_workload,
        },
        workspaces::declarations,
    },
    receipts::{self, RequestKind},
    scope::Scope,
};

fn template_mounts(
    connection: &Connection,
    project: ProjectId,
    template: &Template,
) -> Result<Vec<VolumeMount>> {
    let mounts = resolve_mounts(connection, project, &template.launch.mounts)?;
    let target = match &template.placement {
        Placement::Local => None,
        Placement::Cluster { .. } => match mounts.first() {
            Some(mount) => Some(
                find_volume(
                    connection,
                    Scope::Project(project),
                    mount.volume.to_string(),
                )?
                .worker
                .ok_or_else(|| {
                    StoreError::conflict("cluster mounts require a volume on an enrolled worker")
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
) -> Result<()> {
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
) -> Result<Option<Workload>> {
    receipts::replay(
        connection,
        Scope::Project(project),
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
    project: Scope,
    target: &Target<WorkloadId>,
    id: RequestId,
    replicas: u16,
) -> Result<Option<Workload>> {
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
            } if accepted == replicas && target.matches(&workload, &original) => Some(workload),
            _ => None,
        },
    )?
    .map(|workload| find_by_id(connection, workload))
    .transpose()
}

fn replayed_rollback(
    connection: &Connection,
    project: Scope,
    target: &Target<WorkloadId>,
    id: RequestId,
    selected: RevisionId,
) -> Result<Option<Workload>> {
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
            } if revision == selected && target.matches(&workload, &original) => Some(workload),
            _ => None,
        },
    )?
    .map(|workload| find_by_id(connection, workload))
    .transpose()
}

fn admit_deployment(
    tx: &Transaction<'_>,
    home: Option<ProjectId>,
    project: ProjectId,
    spec: &Spec,
    source: Option<&RunSource>,
) -> Result<()> {
    egress::validate_selection(tx, project, spec.template.launch.egress)?;
    projects::terms(tx, project)?.check_workload(spec)?;
    policy::check(tx, home, project, &spec.template.launch)?;
    bundles::check(tx, project, &spec.template.launch.bundles)?;
    if spec.template.events {
        ledgers::ensure_events(
            tx,
            home,
            project,
            &ledgers::events_name(&spec.template.name),
        )?;
    }

    if matches!(spec.template.launch.source, Source::Template(_)) && source.is_none() {
        return Err(StoreError::conflict(
            "template workloads require source resolution before acceptance",
        ));
    }

    private_network::validate_attachment(tx, project, spec.template.launch.private_network.as_ref())
}

fn redeclare(tx: &Transaction<'_>, mut workload: Workload, spec: &Spec) -> Result<Workload> {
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
    home: Option<ProjectId>,
    project: ProjectId,
    spec: &Spec,
    created_by: Option<Principal>,
) -> Result<Workload> {
    quota::admit_record(tx, home, project, Limit::Workloads)?;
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

fn accept_source(tx: &Transaction<'_>, workload: &Workload, source: &RunSource) -> Result<()> {
    let revision = revision(tx, workload.revision)?;
    if workload_sources::find(tx, workload.revision)?.state == AcquisitionState::Deferred {
        workload_sources::accept_template(tx, &revision, source)?;
    }
    Ok(())
}

pub(crate) fn deploy_with_source(
    tx: &Transaction<'_>,
    home: Option<ProjectId>,
    project: ProjectId,
    id: RequestId,
    spec: Valid<Spec>,
    source: Option<&RunSource>,
    created_by: Option<Principal>,
    wall: UnixMillis,
) -> Result<Workload> {
    let spec = spec.into_inner();
    if let Some(workload) = replayed_deployment(tx, project, id, &spec)? {
        return Ok(workload);
    }

    admit_deployment(tx, home, project, &spec, source)?;
    let mut workload = match find(tx, Scope::Project(project), &spec.template.name) {
        Ok(old) => redeclare(tx, old, &spec)?,
        Err(StoreError::NotFound {
            resource: Resource::Workload,
            ..
        }) => declare(tx, home, project, &spec, created_by)?,
        Err(error) => return Err(error),
    };
    if let Some(source) = source {
        accept_source(tx, &workload, source)?;
    }

    if autoscale::configure(tx, &workload, spec.autoscale.as_ref())? {
        workload.generation = increment(workload.generation)?;
    }

    reconcile_slots(tx, &mut workload)?;
    start_rollout(tx, &mut workload, wall)?;
    update_workload(tx, &workload, wall)?;
    receipts::insert(
        tx,
        Scope::Project(project),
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
) -> Result<Template> {
    // A revision of another workload, perhaps another project's, reads as
    // missing.
    if prior.workload != workload.id {
        return Err(StoreError::not_found(
            Resource::Revision,
            prior.id.to_string(),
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
    pub fn replay_deploy_workload(&self, id: RequestId, spec: &Spec) -> Result<Option<Workload>> {
        replayed_deployment(&self.connection, self.project(), id, spec)
    }

    pub fn deploy_workload(
        &mut self,
        id: RequestId,
        spec: Valid<Spec>,
        wall: UnixMillis,
    ) -> Result<Workload> {
        self.deploy_workload_with_source(id, spec, None, wall)
    }

    pub fn deploy_workload_with_source(
        &mut self,
        id: RequestId,
        spec: Valid<Spec>,
        source: Option<RunSource>,
        wall: UnixMillis,
    ) -> Result<Workload> {
        let project = self.project();
        let tx = self.connection.write()?;
        if replayed_deployment(&tx, project, id, &spec)?.is_none() {
            let before = match find(&tx, Scope::Project(project), &spec.template.name) {
                Ok(old) => old.desired_replicas,
                Err(StoreError::NotFound { .. }) => 0,
                Err(error) => return Err(error),
            };
            let added = spec.replicas.saturating_sub(before);
            quota::admit(
                &tx,
                self.home,
                project,
                &quota::replicas(&spec.template.launch, added),
            )?;
        }

        let workload = deploy_with_source(
            &tx,
            self.home,
            project,
            id,
            spec,
            source.as_ref(),
            self.actor.clone(),
            wall,
        )?;
        tx.commit()?;
        Ok(workload)
    }

    pub fn replay_scale_workload(
        &self,
        target: impl Into<Target<WorkloadId>>,
        id: RequestId,
        replicas: u16,
    ) -> Result<Option<Workload>> {
        let target = target.into();
        replayed_scale(&self.connection, self.scope, &target, id, replicas)
    }

    pub fn scale_workload(
        &mut self,
        target: impl Into<Target<WorkloadId>>,
        id: RequestId,
        replicas: u16,
        wall: UnixMillis,
    ) -> Result<Workload> {
        let target = target.into();
        let tx = self.connection.write()?;
        if let Some(workload) = replayed_scale(&tx, self.scope, &target, id, replicas)? {
            return Ok(workload);
        }

        let mut workload = find(&tx, self.scope, &target)?;
        projects::terms(&tx, workload.project)?
            .check(Ceiling::WorkloadReplicas, u64::from(replicas))?;
        let added = replicas.saturating_sub(workload.desired_replicas);
        let template = revision(&tx, workload.revision)?;
        quota::admit(
            &tx,
            self.home,
            workload.project,
            &quota::replicas(&template.spec.launch, added),
        )?;
        scale_in_transaction(&tx, &mut workload, replicas, wall)?;
        autoscale::pause(&tx, workload.id, "manual scale")?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Workload,
            id,
            &Request::Scale {
                target: target.to_string(),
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
        target: impl Into<Target<WorkloadId>>,
        id: RequestId,
        selected: RevisionId,
        wall: UnixMillis,
    ) -> Result<Workload> {
        let target = target.into();
        let tx = self.connection.write()?;
        if let Some(workload) = replayed_rollback(&tx, self.scope, &target, id, selected)? {
            return Ok(workload);
        }

        let mut workload = find(&tx, self.scope, &target)?;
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
        start_rollout(&tx, &mut workload, wall)?;
        update_workload(&tx, &workload, wall)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Workload,
            id,
            &Request::Rollback {
                target: target.to_string(),
                workload: workload.id,
                revision: selected,
                selection: desired(&workload),
            },
        )?;
        tx.commit()?;
        Ok(workload)
    }
}
