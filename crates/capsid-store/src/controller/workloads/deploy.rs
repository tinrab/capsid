use std::collections::BTreeMap;

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    JobRunId, ProjectId, RequestId, RevisionId, Valid, VolumeMount, WorkloadId,
    profile::Ceiling,
    project::Limit,
    time::UnixMillis,
    volume::Volume,
    workload::{
        AcquisitionState, Expectation, Kind, Lifecycle, Revision, Spec, State, Template,
        UpdateStrategy, Workload,
    },
};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore, autoscale, autoscale_queue, bundles, checkpoints, datasets, egress,
        job_groups, jobs, ledgers, private_network,
        projects::{
            self,
            policy::{self, Shape},
            quota,
        },
        scripts::{refuse_managed, refuse_name},
        volumes::{resolve_mounts, validate_placed_mounts},
        workload_sources,
        workloads::{
            Request, claims, find, find_revision, insert_workload, progress, scale_in_transaction,
            scaling::{
                desired, increment, reconcile_slots, start_rollout, validate_template_change,
            },
            update_workload,
        },
        workspaces::declarations,
    },
    named,
    receipts::{self, RequestKind},
    scope::{Requester, Scope},
};

const INSERT_REVISION: &str = "
    INSERT INTO workload_revisions (id, workload, number, record)
    SELECT ?1, ?2, COALESCE(MAX(number), 0) + 1, ?3 FROM workload_revisions WHERE workload = ?2";

fn template_mounts(
    connection: &Connection,
    project: ProjectId,
    template: &Template,
) -> Result<Vec<VolumeMount>> {
    let runtime = template.launch.runtime;
    let mounts = resolve_mounts(connection, project, runtime, &template.launch.mounts)?;
    if let Some(mount) = mounts.first() {
        let worker = match template.launch.placement.node {
            Some(node) => node,
            None => {
                named::find_named::<Volume>(connection, Scope::Project(project), mount.volume)?
                    .worker
            }
        };
        validate_placed_mounts(connection, project, runtime, &mounts, worker, None)?;
    }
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
    ledgers::check_alone(connection, project, workload, &template.launch.ledgers)?;
    let revision = Revision {
        workspaces: declarations::resolve(connection, project, &template.launch.workspaces)?,
        id,
        workload,
        spec: template.clone(),
        mounts: template_mounts(connection, project, template)?,
        seed: checkpoints::seed(connection, project, template)?,
    };
    records::execute(
        connection,
        INSERT_REVISION,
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
    .map(|workload| find(connection, workload))
    .transpose()
}

fn replayed_scale(
    connection: &Connection,
    scope: Scope,
    target: &Target<WorkloadId>,
    id: RequestId,
    replicas: u16,
) -> Result<Option<Workload>> {
    receipts::replay(
        connection,
        scope,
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
    .map(|workload| find(connection, workload))
    .transpose()
}

fn replayed_rollback(
    connection: &Connection,
    scope: Scope,
    target: &Target<WorkloadId>,
    id: RequestId,
    selected: RevisionId,
) -> Result<Option<Workload>> {
    receipts::replay(
        connection,
        scope,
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
    .map(|workload| find(connection, workload))
    .transpose()
}

fn admit_deployment(
    connection: &Connection,
    home: Option<ProjectId>,
    project: ProjectId,
    spec: &Spec,
) -> Result<()> {
    egress::validate_selection(connection, project, spec.template.launch.egress.policy()?)?;
    projects::terms(connection, project)?.check_workload(spec)?;
    policy::check(connection, home, project, Shape::try_from(&spec.template)?)?;
    bundles::check(connection, project, &spec.template.launch.bundles)?;
    claims::check_names(connection, project, &spec.template, spec.replicas)?;
    private_network::validate_attachment(
        connection,
        project,
        spec.template.launch.private_attachment()?.as_ref(),
    )
}

fn redeclare(connection: &Connection, mut workload: Workload, spec: &Spec) -> Result<Workload> {
    if job_groups::membership(connection, workload.id)?.is_some() {
        return Err(StoreError::conflict(
            "group members are immutable; replay their accepted submission or use workload retry",
        ));
    }

    if workload.state != Lifecycle::Active {
        return Err(StoreError::conflict("workload removal is in progress"));
    }

    // A system workload's count follows its workers, not the manifest.
    let replicas = if workload.system {
        workload.desired_replicas
    } else {
        autoscale::configured_count(
            connection,
            &workload,
            spec.autoscale.as_ref(),
            spec.replicas,
        )?
    };
    let current = find_revision(connection, workload.revision)?;
    if current.spec != spec.template {
        claims::check_sizes(&current.spec, &spec.template)?;
        autoscale_queue::supersede(connection, workload.id, "template updated")?;
        validate_template_change(
            connection,
            &workload,
            &current.spec,
            &spec.template,
            replicas,
        )?;
        let next = RevisionId::new();
        insert_revision(
            connection,
            workload.project,
            next,
            workload.id,
            &spec.template,
        )?;
        workload.revision = next;
        workload.template_generation = increment(workload.template_generation)?;
        workload.generation = increment(workload.generation)?;
        workload.update = spec.template.effective_update();
    } else if workload.desired_replicas != replicas
        || workload.failover != spec.failover
        || workload.disruption != spec.disruption
    {
        workload.generation = increment(workload.generation)?;
    }

    workload.desired_replicas = replicas;
    workload.failover = spec.failover;
    workload.disruption = spec.disruption.clone();
    Ok(workload)
}

fn declare(
    connection: &Connection,
    by: &Requester,
    project: ProjectId,
    spec: &Spec,
    owner: Owner,
    now: UnixMillis,
) -> Result<Workload> {
    if owner == Owner::Project {
        quota::admit_record(connection, by.home, project, Limit::Workloads)?;
    }

    let mut workload = Workload {
        created_by: by.actor.clone(),
        project,
        failover: spec.failover,
        generation: 1,
        template_generation: 1,
        update: spec.template.effective_update(),
        disruption: spec.disruption.clone(),
        system: spec.template.kind == Kind::System,
        script_host: None,
        id: WorkloadId::new(),
        name: spec.template.name.clone(),
        revision: RevisionId::new(),
        state: Lifecycle::Active,
        job: (spec.template.kind == Kind::Job).then(JobRunId::new),
        schedule: None,
        replicas: Vec::new(),
        desired_replicas: if spec.template.kind == Kind::System {
            0
        } else {
            spec.replicas
        },
        update_status: None,
        healthy: None,
        remove_volumes: false,
        claimed: BTreeMap::new(),
    };
    progress::track(connection, &mut workload, now)?;
    insert_workload(connection, &workload, now)?;
    insert_revision(
        connection,
        project,
        workload.revision,
        workload.id,
        &spec.template,
    )?;
    jobs::insert_initial(connection, &workload, now)?;
    Ok(workload)
}

// What a new workload counts toward.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Owner {
    Project,

    // The workload that runs the project's scripts, which Capsid keeps.
    ScriptHost,

    // The group has its own limit on members.
    JobGroup,
}

pub(crate) fn deploy(
    connection: &Connection,
    by: &Requester,
    project: ProjectId,
    id: RequestId,
    spec: Valid<Spec>,
    owner: Owner,
    now: UnixMillis,
) -> Result<Workload> {
    let spec = spec.into_inner();
    if let Some(workload) = replayed_deployment(connection, project, id, &spec)? {
        return Ok(workload);
    }

    admit_deployment(connection, by.home, project, &spec)?;
    // The receipt keeps what was asked for, and the revision what it found.
    let asked = spec.clone();
    let mut spec = spec;
    datasets::pin(connection, project, &mut spec.template.launch.datasets)?;
    let mut workload = match named::get_in::<Workload>(connection, project, &spec.template.name)? {
        Some(old) => redeclare(connection, old, &spec)?,
        None => declare(connection, by, project, &spec, owner, now)?,
    };
    claims::grow(connection, by.home, project, &spec.template, now)?;

    if autoscale::configure(connection, &workload, spec.autoscale.as_ref())? {
        workload.generation = increment(workload.generation)?;
    }

    reconcile_slots(connection, &mut workload, now)?;
    start_rollout(connection, &mut workload, now)?;
    update_workload(connection, &workload, now)?;
    receipts::insert(
        connection,
        Scope::Project(project),
        RequestKind::Workload,
        id,
        &Request::Deploy {
            spec: Box::new(asked),
            workload: workload.id,
            selection: desired(&workload),
            job: workload.job,
        },
        now,
    )?;
    Ok(workload)
}

fn check_expectation(expect: Expectation, current: Option<&Workload>) -> Result<()> {
    let generation = current.map(|workload| workload.generation);
    if expect.holds(generation) {
        return Ok(());
    }

    Err(StoreError::conflict(match generation {
        Some(generation) => {
            format!("the workload changed since the plan: it is at generation {generation}")
        }
        None => "the workload no longer exists".to_owned(),
    }))
}

// Charges the replicas a deploy adds against the project's quota.
pub(crate) fn admit_replicas(
    connection: &Connection,
    home: Option<ProjectId>,
    project: ProjectId,
    spec: &Spec,
    current: Option<&Workload>,
) -> Result<()> {
    let added = spec
        .replicas
        .saturating_sub(current.map_or(0, |workload| workload.desired_replicas));
    quota::admit(
        connection,
        home,
        project,
        &quota::replicas(&spec.template.launch, added),
    )
}

fn rollback_template(
    connection: &Connection,
    workload: &Workload,
    prior: &Revision,
) -> Result<Template> {
    // A revision of another workload, perhaps another project's, reads as
    // missing.
    if prior.workload != workload.id {
        return Err(StoreError::missing(
            Resource::Revision,
            prior.id.to_string(),
        ));
    }

    if !matches!(
        workload_sources::find(connection, prior.id)?.state,
        AcquisitionState::Ready { .. }
    ) {
        return Err(StoreError::conflict(
            "revision has no pinned image; acquisition never completed",
        ));
    }

    let mut template = prior.spec.clone();
    let mut has_mounts = !prior.mounts.is_empty();
    for replica in &workload.replicas {
        has_mounts |= !find_revision(connection, replica.revision)?
            .mounts
            .is_empty();
    }

    if has_mounts {
        template.update.strategy = UpdateStrategy::StopBeforeStart;
        template.update.max_parallel = 1;
    }
    Ok(template)
}

// Moves a workload back to an earlier revision of its own; the caller starts
// the rollout.
pub(crate) fn roll_back(
    connection: &Connection,
    workload: &mut Workload,
    selected: RevisionId,
    now: UnixMillis,
) -> Result<()> {
    let prior = find_revision(connection, selected)?;
    let template = rollback_template(connection, workload, &prior)?;
    let current = find_revision(connection, workload.revision)?;
    validate_template_change(
        connection,
        workload,
        &current.spec,
        &template,
        workload.desired_replicas,
    )?;
    ledgers::check_alone(
        connection,
        workload.project,
        workload.id,
        &template.launch.ledgers,
    )?;
    workload.generation = increment(workload.generation)?;
    workload.template_generation = increment(workload.template_generation)?;
    workload.revision = selected;
    workload.update = template.effective_update();
    // Replicas that already run the revision keep running it.
    for replica in &mut workload.replicas {
        if replica.revision == selected
            && matches!(replica.state, State::Bound { .. })
            && replica.active_rollout().is_none()
        {
            replica.generation = workload.template_generation;
        }
    }
    reconcile_slots(connection, workload, now)
}

impl ControllerStore {
    pub fn replay_deploy_workload(&self, id: RequestId, spec: &Spec) -> Result<Option<Workload>> {
        replayed_deployment(&self.connection, self.project(), id, spec)
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn deploy_workload(
        &mut self,
        id: RequestId,
        spec: Valid<Spec>,
        now: UnixMillis,
    ) -> Result<Workload> {
        self.deploy_workload_expecting(id, spec, None, now)
    }

    pub fn deploy_workload_expecting(
        &mut self,
        id: RequestId,
        spec: Valid<Spec>,
        expect: Option<Expectation>,
        now: UnixMillis,
    ) -> Result<Workload> {
        let project = self.project();
        let by = self.requester();
        let tx = self.connection.write()?;
        if replayed_deployment(&tx, project, id, &spec)?.is_none() {
            refuse_name(spec.template.name.as_str())?;
            let before = named::get_in::<Workload>(&tx, project, &spec.template.name)?;
            if let Some(expect) = expect {
                check_expectation(expect, before.as_ref())?;
            }

            admit_replicas(&tx, self.home, project, &spec, before.as_ref())?;
        }

        let workload = deploy(&tx, &by, project, id, spec, Owner::Project, now)?;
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
        now: UnixMillis,
    ) -> Result<Workload> {
        let target = target.into();
        let tx = self.connection.write()?;
        if let Some(workload) = replayed_scale(&tx, self.scope, &target, id, replicas)? {
            return Ok(workload);
        }

        let mut workload = named::find_named::<Workload>(&tx, self.scope, &target)?;
        refuse_managed(&workload)?;
        projects::terms(&tx, workload.project)?
            .check(Ceiling::WorkloadReplicas, u64::from(replicas))?;
        let added = replicas.saturating_sub(workload.desired_replicas);
        let template = find_revision(&tx, workload.revision)?;
        quota::admit(
            &tx,
            self.home,
            workload.project,
            &quota::replicas(&template.spec.launch, added),
        )?;
        claims::check_names(&tx, workload.project, &template.spec, replicas)?;
        scale_in_transaction(&tx, &mut workload, replicas, &BTreeMap::new(), now)?;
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
            now,
        )?;
        tx.commit()?;
        Ok(workload)
    }

    pub fn rollback_workload(
        &mut self,
        target: impl Into<Target<WorkloadId>>,
        id: RequestId,
        selected: RevisionId,
        now: UnixMillis,
    ) -> Result<Workload> {
        let target = target.into();
        let tx = self.connection.write()?;
        if let Some(workload) = replayed_rollback(&tx, self.scope, &target, id, selected)? {
            return Ok(workload);
        }

        let mut workload = named::find_named::<Workload>(&tx, self.scope, &target)?;
        refuse_managed(&workload)?;
        roll_back(&tx, &mut workload, selected, now)?;
        autoscale::pause(&tx, workload.id, "manual rollback")?;
        start_rollout(&tx, &mut workload, now)?;
        update_workload(&tx, &workload, now)?;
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
            now,
        )?;
        tx.commit()?;
        Ok(workload)
    }
}
