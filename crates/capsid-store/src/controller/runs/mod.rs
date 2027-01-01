use std::{collections::BTreeSet, mem};

use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    AttemptId, CheckpointId, DesiredState, Instance, InstanceId, InstanceSpec, Name, NodeId,
    ObservedState, Operation, OperationId, OperationKind, OperationSource, OperationState,
    ProjectId, RequestId, RunSpec, StartupStage,
    access::Principal,
    api::Creation,
    event::{Detail, Kind as EventKind},
    execution::{ACTIVE_CAPACITY, KEPT_CAPACITY},
    placement::Blocked,
    profile::Ceiling,
    restart::Control,
    run::{self, RunIntent, RunSource, RunStage},
    standby::Saves,
    time::UnixMillis,
};
use capsid_placement::{Candidate, Choice};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore, buckets, bundles, checkpoints, datasets, egress, events, functions,
        instances::{
            self, CreationLookup, find_operation_for_request, get_created, get_creation,
            get_intent, insert_instance, insert_operation, update_instance, update_intent,
        },
        job_groups, ledgers,
        placement::{self, Incoming, Placed, Refused},
        pools, private_network,
        projects::{
            self,
            policy::{self, Shape},
            quota,
        },
        volumes::{
            ClaimedVolume, Fork, create_fork_volumes, resolve_mounts, validate_placed_mounts,
        },
        waiting::Queue,
        workloads, workspaces,
    },
    named, receipts,
    scope::{Scope, in_scope},
};

const MAX_PENDING_RUNS: u64 = 1024;

const COUNT_PENDING_RUNS: &str = concat!(
    "
    SELECT COUNT(*) FROM run_intents
    WHERE name IS NOT NULL
        AND (",
    in_scope!("?1"),
    ")"
);

const INSERT_RUN_INTENT: &str =
    "INSERT INTO run_intents (request, project, name, record) VALUES (?1, ?2, ?3, ?4)";

const LIST_RUN_INTENTS: &str = concat!(
    "
    SELECT record FROM run_intents
    WHERE name IS NOT NULL
        AND (",
    in_scope!("?1"),
    ")
    ORDER BY rowid"
);

impl events::Evented for RunIntent {
    const KIND: EventKind = EventKind::Run;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.request_id.to_string()
    }

    fn name(&self) -> Option<String> {
        Some(self.run.name.to_string())
    }

    fn state(&self) -> String {
        self.state.kind().to_string()
    }

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        let mut details = Vec::new();
        match &after.state {
            run::State::Pending { stage, blocked } => {
                let (old_stage, old_reason) = match before.map(|before| &before.state) {
                    Some(run::State::Pending { stage, blocked }) => (
                        Some(*stage),
                        blocked.as_ref().map(|blocked| blocked.reason.as_str()),
                    ),
                    _ => (None, None),
                };
                if old_stage != Some(*stage) {
                    details.push(Detail::Stage { stage: *stage });
                }

                if let Some(blocked) = blocked
                    && old_reason != Some(blocked.reason.as_str())
                {
                    details.push(Detail::Reason {
                        reason: blocked.reason.clone(),
                    });
                }
            }
            // A settled run's details are news only when it settles.
            _ if before.is_some_and(|before| before.state() == after.state()) => {}
            run::State::Created { instance } => details.push(Detail::Instance {
                instance: *instance,
            }),
            run::State::Failed { reason } => details.push(Detail::Reason {
                reason: reason.clone(),
            }),
            run::State::Cancelled => {}
        }
        details
    }
}

pub struct NewInstance<'a> {
    pub request: RequestId,

    pub spec: InstanceSpec,

    pub run: Option<RunSpec>,

    pub placement: Placement<'a>,

    pub fork: Option<CheckpointId>,

    // The claims a seeded replica's fork volumes are for, in the order of its
    // mounts.
    pub claims: Vec<ClaimedVolume>,

    // The instance a relocation replaces; the new instance takes its name.
    pub replaces: Option<InstanceId>,

    pub project: Option<ProjectId>,

    // Whether it waits in line for room though nothing else keeps its place.
    pub queued: bool,

    pub now: UnixMillis,
}

impl<'a> NewInstance<'a> {
    pub fn new(request: RequestId, spec: InstanceSpec, now: UnixMillis) -> Self {
        Self {
            request,
            spec,
            run: None,
            placement: Placement::Scheduled(&[]),
            fork: None,
            claims: Vec::new(),
            replaces: None,
            project: None,
            queued: false,
            now,
        }
    }

    pub fn in_project(mut self, project: ProjectId) -> Self {
        self.project = Some(project);
        self
    }

    pub fn replaces(mut self, instance: InstanceId) -> Self {
        self.replaces = Some(instance);
        self
    }

    pub fn fork(mut self, checkpoint: CheckpointId) -> Self {
        self.fork = Some(checkpoint);
        self
    }

    pub fn queued(mut self, queued: bool) -> Self {
        self.queued = queued;
        self
    }

    pub fn claimed(mut self, claims: Vec<ClaimedVolume>) -> Self {
        self.claims = claims;
        self
    }

    pub fn run(mut self, input: RunSpec) -> Self {
        self.run = Some(input);
        self
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn on(mut self, worker: NodeId) -> Self {
        self.placement = Placement::Worker(worker);
        self
    }

    pub fn targeted(mut self, worker: NodeId, candidates: &'a [Candidate]) -> Self {
        self.placement = Placement::Targeted { worker, candidates };
        self
    }

    pub fn scheduled(mut self, candidates: &'a [Candidate]) -> Self {
        self.placement = Placement::Scheduled(candidates);
        self
    }
}

#[derive(Clone, Copy)]
pub enum Placement<'a> {
    #[cfg(any(test, feature = "testing"))]
    Worker(NodeId),

    Targeted {
        worker: NodeId,
        candidates: &'a [Candidate],
    },

    Scheduled(&'a [Candidate]),
}

impl Placement<'_> {
    pub fn target(self) -> Option<NodeId> {
        match self {
            #[cfg(any(test, feature = "testing"))]
            Self::Worker(worker) => Some(worker),
            Self::Targeted { worker, .. } => Some(worker),
            Self::Scheduled(_) => None,
        }
    }

    // Only the test variant, `Worker`, has no candidates.
    #[cfg_attr(not(any(test, feature = "testing")), expect(clippy::unnecessary_wraps))]
    fn candidates(&self) -> Option<&[Candidate]> {
        match *self {
            Self::Targeted { candidates, .. } | Self::Scheduled(candidates) => Some(candidates),
            #[cfg(any(test, feature = "testing"))]
            Self::Worker(_) => None,
        }
    }
}

// What a run that starts a sandbox for its owner must ask for.
pub(crate) struct OwnedLaunch {
    pub project: ProjectId,

    pub run: RunSpec,

    pub source: RunSource,
}

const RUN_PROJECT: &str = "SELECT project FROM run_intents WHERE request = ?1";

const LAUNCH_PROJECT: &str = "
    SELECT w.project FROM workload_launches l
    JOIN workloads w ON w.id = l.workload WHERE l.request = ?1";

const POOL_PROJECT: &str = "
    SELECT p.project FROM pool_members m
    JOIN sandbox_pools p ON p.id = m.pool WHERE m.request = ?1";

const FUNCTION_PROJECT: &str = "
    SELECT f.project FROM function_runners r
    JOIN functions f ON f.id = r.function WHERE r.request = ?1";

const RUN_NAME_OWNER: &str = "SELECT request FROM run_intents WHERE project = ?1 AND name = ?2";

const OPERATION_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM operations WHERE request = ?1)";

const COUNT_ACTIVE_ON_WORKER: &str = "
    SELECT COUNT(*) FROM instances
    WHERE node = ?1 AND state NOT IN ('stopped', 'failed', 'interrupted', 'removed')";

const COUNT_KEPT_ON_WORKER: &str = "
    SELECT COUNT(*) FROM instances
    WHERE node = ?1 AND state <> 'removed'";

impl ControllerStore {
    pub fn get_run_intent(&self, request: RequestId) -> Result<Option<RunIntent>> {
        match get_intent(&self.connection, request)? {
            Some(intent) if self.sees(intent.project)? => Ok(Some(intent)),
            _ => Ok(None),
        }
    }

    pub fn get_creation(&self, request: RequestId) -> Result<Option<Creation>> {
        let tx = self.connection.snapshot()?;
        let Some(instance) = get_created(&tx, request)? else {
            return Ok(None);
        };
        if !self.sees(instance.project)? {
            return Ok(None);
        }
        Ok(Some(Creation {
            instance,
            operation: find_operation_for_request(&tx, request)?,
        }))
    }

    pub fn begin_run(
        &mut self,
        request: RequestId,
        run: RunSpec,
        source: RunSource,
        now: UnixMillis,
    ) -> Result<RunIntent> {
        let own = self.project();
        let tx = self.connection.write()?;
        // A pool member or a function's sandbox runs in the project of its owner;
        // the controller loop that starts it has no project of its own.
        let owned = match pools::launch_source(&tx, request)? {
            Some(launch) => Some(launch),
            None => functions::launch_source(&tx, request)?,
        };
        let project = owned.as_ref().map_or(own, |launch| launch.project);
        if let Some(old) = get_intent(&tx, request)? {
            if old.project != project || old.run != run {
                return Err(receipts::reused());
            }
            return Ok(old);
        }

        egress::validate_selection(&tx, project, run.launch.egress.policy()?)?;
        if let Some(accepted) = owned {
            if run != accepted.run || source != accepted.source {
                return Err(StoreError::conflict(
                    "launch does not match the pinned environment of its owner",
                ));
            }
        } else {
            policy::check(&tx, self.home, project, Shape::try_from(&run.launch)?)?;
            bundles::check(&tx, project, &run.launch.bundles)?;
            quota::admit(&tx, self.home, project, &quota::replicas(&run.launch, 1))?;
        }

        if let Some(node) = run.launch.placement.node {
            placement::admit_node(&tx, node)?;
        }

        if records::exists(&tx, OPERATION_EXISTS, [request])? {
            return Err(receipts::reused());
        }

        ensure_name_free(&tx, project, request, &run.name)?;
        quota::admit_queued(
            &tx,
            project,
            COUNT_PENDING_RUNS,
            MAX_PENDING_RUNS,
            "pending run queue",
        )?;

        ledgers::check(&tx, project, &run.launch.ledgers)?;
        buckets::check(&tx, project, &run.launch.buckets)?;
        // Only a check: the instance pins its datasets when it is created.
        datasets::pin(&tx, project, &mut run.launch.datasets.clone())?;
        let intent = RunIntent {
            workspaces: workspaces::declarations::resolve(&tx, project, &run.launch.workspaces)?,
            mounts: resolve_mounts(&tx, project, run.launch.runtime, &run.launch.mounts)?,
            request_id: request,
            project,
            run,
            source,
            state: run::State::Pending {
                stage: RunStage::Queued,
                blocked: None,
            },
        };
        records::execute(
            &tx,
            INSERT_RUN_INTENT,
            params![request, project, intent.run.name, records::encode(&intent)?],
        )?;
        events::record(&tx, None, &intent, now)?;
        tx.commit()?;
        Ok(intent)
    }

    pub fn list_pending_runs(&self) -> Result<Vec<RunIntent>> {
        records::list(&self.connection, LIST_RUN_INTENTS, [self.scope.glob()])
    }

    pub fn advance_run(
        &mut self,
        request: RequestId,
        state: run::State,
        now: UnixMillis,
    ) -> Result<RunIntent> {
        let tx = self.connection.write()?;
        let mut intent = get_intent(&tx, request)?.ok_or_else(|| missing(request))?;
        if !matches!(intent.state, run::State::Pending { .. }) {
            return Ok(intent);
        }

        if intent.state != state {
            intent.state = state;
            update_intent(&tx, &intent, now)?;
        }

        tx.commit()?;
        Ok(intent)
    }

    // The run waits for room with the image that its name means now, since the
    // name may move before there is any.
    pub fn hold_run(
        &mut self,
        request: RequestId,
        spec: InstanceSpec,
        blocked: Blocked,
        now: UnixMillis,
    ) -> Result<RunIntent> {
        let tx = self.connection.write()?;
        let mut intent = get_intent(&tx, request)?.ok_or_else(|| missing(request))?;
        let state = run::State::Pending {
            stage: RunStage::Capacity,
            blocked: Some(blocked),
        };
        if !matches!(intent.state, run::State::Pending { .. }) || intent.state == state {
            return Ok(intent);
        }

        intent.source = RunSource::Resolved {
            spec: Box::new(spec),
        };
        intent.state = state;
        update_intent(&tx, &intent, now)?;
        tx.commit()?;
        Ok(intent)
    }

    pub fn cancel_run(&mut self, request: RequestId, now: UnixMillis) -> Result<RunIntent> {
        let intent = self
            .get_run_intent(request)?
            .ok_or_else(|| missing(request))?;
        match intent.state {
            run::State::Pending { .. } => self.advance_run(request, run::State::Cancelled, now),
            run::State::Cancelled => Ok(intent),
            run::State::Created { instance } => Err(StoreError::conflict(format!(
                "run request already created instance {instance}; use stop on that instance"
            ))),
            run::State::Failed { .. } => Err(StoreError::conflict("run request already failed")),
        }
    }

    pub fn replay_create_instance(
        &self,
        request: RequestId,
        spec: &InstanceSpec,
    ) -> Result<Option<Creation>> {
        get_creation(
            &self.connection,
            self.scope,
            request,
            CreationLookup::Resolved(spec),
        )
    }

    pub fn replay_create_run(
        &self,
        request: RequestId,
        input: &RunSpec,
    ) -> Result<Option<Creation>> {
        get_creation(
            &self.connection,
            self.scope,
            request,
            CreationLookup::Named(input),
        )
    }

    pub fn create_instance(&mut self, new: NewInstance<'_>) -> Result<Creation> {
        self.create_instances([new])?
            .pop()
            .ok_or_else(|| StoreError::conflict("the creation returned no instance"))
    }

    // Creates every instance, or none when one of them is refused.
    pub fn create_instances<'a>(
        &mut self,
        instances: impl IntoIterator<Item = NewInstance<'a>>,
    ) -> Result<Vec<Creation>> {
        self.create_instances_with(instances, |_, _| Ok(()))
    }

    // The same, with what `keep` records of them.
    pub(crate) fn create_instances_with<'a>(
        &mut self,
        instances: impl IntoIterator<Item = NewInstance<'a>>,
        keep: impl FnOnce(&Connection, &[Creation]) -> Result<()>,
    ) -> Result<Vec<Creation>> {
        let creator = Creator {
            scope: self.scope,
            home: self.home,
            actor: self.actor.clone(),
        };
        let waiting = &mut self.waiting;
        let tx = self.connection.write()?;
        let mut creations = Vec::new();
        let mut changed = false;
        for new in instances {
            let (request, now) = (new.request, new.now);
            let outcome = creator.create(&tx, waiting, new);
            match &outcome {
                Ok(Outcome::Refused(_)) => {}
                Ok(Outcome::Created(_)) => waiting.placed(request, now),
                // What fails for another reason than room keeps none from others.
                Ok(Outcome::Replayed(_)) | Err(_) => waiting.forget(request),
            }

            match outcome? {
                Outcome::Replayed(creation) => creations.push(creation),
                Outcome::Created(creation) => {
                    creations.push(creation);
                    changed = true;
                }
                Outcome::Refused(unplaced) => {
                    // The refusal rolls the creations back; the preemption
                    // commits on its own, and a later try takes the held worker.
                    drop(tx);
                    let Unplaced {
                        project,
                        spec,
                        refused,
                    } = *unplaced;
                    if let Some(entry) = refused.entry {
                        waiting.measured(refused.shares);
                        waiting.refused(entry);
                    }

                    if let Some(preemption) = &refused.preemption {
                        let tx = self.connection.write()?;
                        placement::preempt(&tx, project, request, &spec, preemption, now)?;
                        tx.commit()?;
                    } else if let Some(choice) = &refused.reservation {
                        let tx = self.connection.write()?;
                        placement::hold(&tx, project, request, &spec, choice, now)?;
                        tx.commit()?;
                    }
                    return Err(StoreError::unplaced(refused.refusal));
                }
            }
        }

        if changed {
            keep(&tx, &creations)?;
            tx.commit()?;
        }
        Ok(creations)
    }
}

fn missing(request: RequestId) -> StoreError {
    StoreError::missing(Resource::Run, request.to_string())
}

// An instance and a run that waits for one share their names. A run's own name
// is free to the instance it makes.
fn ensure_name_free(
    connection: &Connection,
    project: ProjectId,
    request: RequestId,
    name: &Name,
) -> Result<()> {
    named::ensure_free::<Instance>(connection, project, name.as_str())?;
    let owner: Option<RequestId> =
        records::value(connection, RUN_NAME_OWNER, params![project, name])?;
    if owner.is_some_and(|owner| owner != request) {
        return Err(StoreError::conflict(format!(
            "{} {name} exists already",
            Resource::Run
        )));
    }
    Ok(())
}

enum Outcome {
    Replayed(Creation),

    Created(Creation),

    Refused(Box<Unplaced>),
}

struct Unplaced {
    project: ProjectId,

    spec: InstanceSpec,

    refused: Refused,
}

// Who creates instances, and the projects they may name.
struct Creator {
    scope: Scope,

    home: Option<ProjectId>,

    actor: Option<Principal>,
}

impl Creator {
    fn create(
        &self,
        connection: &Connection,
        queue: &Queue,
        new: NewInstance<'_>,
    ) -> Result<Outcome> {
        let NewInstance {
            request,
            mut spec,
            run: input,
            placement,
            fork,
            claims,
            replaces,
            project,
            queued,
            now,
        } = new;
        let scope = self.scope;
        let project = launch_project(connection, request, replaces, project, scope)?;
        ledgers::pin(connection, project, &mut spec.ledgers)?;
        buckets::pin(connection, project, &mut spec.buckets)?;
        datasets::pin(connection, project, &mut spec.datasets)?;
        let lookup = match &input {
            Some(input) => CreationLookup::Named(input),
            None if fork.is_some() => CreationLookup::Forked(&spec),
            None => CreationLookup::Resolved(&spec),
        };
        if let Some(creation) = get_creation(connection, scope, request, lookup)? {
            return replayed(creation, placement).map(Outcome::Replayed);
        }

        let admission = Admission {
            home: self.home,
            project,
            request,
            replaces,
        };
        admission.admit(connection, &spec, input.as_ref())?;
        let publisher = workloads::publisher(connection, request)?;
        let script_host = workloads::get_launched(connection, request)?
            .is_some_and(|workload| workload.script_host.is_some());
        let id = InstanceId::new();
        if let Some(source) = replaces {
            take_name(connection, source, id, &spec, now)?;
        }

        // A fork's volumes are made from the checkpoint on the worker it lands
        // on, so the volumes its mounts name don't pin it, and may be gone.
        let source_mounts = fork.map(|_| mem::take(&mut spec.mounts));
        let incoming = Incoming {
            project,
            request,
            spec: &spec,
            queued,
        };
        let choice = match place(connection, queue, incoming, placement, now)? {
            Placed::Worker(choice) => choice,
            Placed::Refused(mut refused) => {
                if replaces.is_some() {
                    refused.preemption = None;
                }
                return Ok(Outcome::Refused(Box::new(Unplaced {
                    project,
                    spec,
                    refused: *refused,
                })));
            }
        };
        let worker = choice.node;
        placement::release(connection, request, now)?;
        if let Some(mounts) = source_mounts {
            spec.mounts = mounts;
        }

        if let Some(checkpoint) = fork {
            let fork = Fork {
                home: self.home,
                project,
                request,
                checkpoint,
                captured: checkpoints::captured_volumes(connection, checkpoint)?,
                claims,
                worker,
                created_by: self.actor.as_ref(),
            };
            create_fork_volumes(connection, fork, &mut spec, now)?;
        }

        let intent = admit_creation(connection, project, request, &spec, worker, fork)?;
        if replaces.is_none() && !has_owner(connection, request)? {
            spec.lifetime_ms = projects::terms_for(connection, project, self.home)?
                .resolve(Ceiling::InstanceLifetimeMs, spec.lifetime_ms)?;
        }

        let lifetime_ends_at = instances::lifetime_ends_at(&spec, now);
        let mut instance = Instance {
            created_by: self.actor.clone(),
            project,
            startup_workspaces: Vec::new(),
            job_group: job_groups::group_for_launch(connection, request)?,
            worker,
            gpu_kind: choice.gpu,
            network_mib: policy::network_mib(connection, project)?,
            publisher,
            script_host,
            pruned_attempts: 0,
            restart: Control::new(spec.restart),
            completion: None,
            replaced_by: None,
            id,
            attempt: AttemptId::new(),
            previous_attempt: None,
            arrived: false,
            private_address: private_network::own_address(
                connection,
                id,
                spec.private_network.as_ref(),
            )?,
            spec,
            creation_input: input,
            desired: DesiredState::Running,
            observed: ObservedState::Pending {
                stage: StartupStage::Admission,
                reason: None,
            },
            operation: OperationId::new(),
            sleep: None,
            saves: Saves::default(),
            sleep_error: None,
            stalled_since: None,
            lifetime_ends_at,
            runs_since: now,
            changes: 0,
            handover: None,
            captured_secrets: match fork {
                Some(checkpoint) => checkpoints::find(connection, checkpoint)?.secrets,
                None => BTreeSet::new(),
            },
            stops_for: None,
            fault: None,
        };
        let operation = record_creation(connection, request, &mut instance, fork, intent, now)?;
        Ok(Outcome::Created(Creation {
            instance,
            operation,
        }))
    }
}

// A repeated creation returns the first one, unless it now names another worker.
fn replayed(creation: Creation, placement: Placement<'_>) -> Result<Creation> {
    if placement
        .target()
        .is_some_and(|target| creation.instance.worker != target)
    {
        return Err(receipts::reused());
    }
    Ok(creation)
}

struct Admission {
    home: Option<ProjectId>,

    project: ProjectId,

    request: RequestId,

    replaces: Option<InstanceId>,
}

impl Admission {
    fn admit(
        &self,
        connection: &Connection,
        spec: &InstanceSpec,
        input: Option<&RunSpec>,
    ) -> Result<()> {
        if input.is_some_and(|input| input.launch.egress != spec.egress.into()) {
            return Err(StoreError::conflict(
                "resolved egress differs from its creation input",
            ));
        }

        egress::validate_selection(connection, self.project, spec.egress)?;
        // A replacement moves an instance the project already pays for and
        // allowed; only its new worker is checked, in placement.
        if self.replaces.is_some() {
            return Ok(());
        }

        policy::check(connection, self.home, self.project, spec)?;
        bundles::check(connection, self.project, &spec.bundles)?;
        if !quota::is_child(connection, self.request)? {
            quota::admit_launch(
                connection,
                self.home,
                self.project,
                Some(self.request),
                &quota::instance(spec),
            )?;
        }
        Ok(())
    }
}

// A replacement takes the name of an instance that nothing replaced yet.
fn take_name(
    connection: &Connection,
    source: InstanceId,
    id: InstanceId,
    spec: &InstanceSpec,
    now: UnixMillis,
) -> Result<()> {
    let mut source = instances::find(connection, source)?;
    if source.spec.name != spec.name || source.replaced_by.is_some() {
        return Err(StoreError::conflict(
            "a replacement takes the name of an instance nothing replaced yet",
        ));
    }

    source.replaced_by = Some(id);
    update_instance(connection, &source, now)
}

fn record_creation(
    connection: &Connection,
    request: RequestId,
    instance: &mut Instance,
    fork: Option<CheckpointId>,
    intent: Option<RunIntent>,
    now: UnixMillis,
) -> Result<Operation> {
    let operation = Operation {
        source: OperationSource::Operator,
        id: instance.operation,
        request_id: request,
        instance: instance.id,
        attempt: Some(instance.attempt),
        action: OperationKind::Create,
        state: OperationState::Pending,
    };
    insert_instance(connection, request, instance, now)?;
    insert_operation(connection, &operation)?;
    workspaces::declarations::attach_declared(connection, instance)?;
    update_instance(connection, instance, now)?;
    if let Some(checkpoint) = fork {
        checkpoints::admit_fork(connection, checkpoint, instance)?;
    }

    if let Some(mut intent) = intent {
        intent.state = run::State::Created {
            instance: instance.id,
        };
        update_intent(connection, &intent, now)?;
    }
    Ok(operation)
}

fn place(
    connection: &Connection,
    queue: &Queue,
    incoming: Incoming<'_>,
    placement: Placement<'_>,
    now: UnixMillis,
) -> Result<Placed> {
    let target = placement.target().or(incoming.spec.placement.node);
    let choice = match (placement.candidates(), target) {
        // Its worker chooses the kind of GPU.
        (None, Some(node)) => Choice { node, gpu: None },
        (candidates, _) => {
            let candidates = candidates.unwrap_or_default();
            let allowed = policy::placement(connection, incoming.project, candidates, target)?
                .into_iter()
                .map(|candidate| candidate.node)
                .filter(|node| target.is_none_or(|target| *node == target))
                .collect();
            match placement::select(connection, queue, incoming, allowed, candidates, now)? {
                Placed::Worker(choice) => choice,
                Placed::Refused(mut refused) => {
                    // A worker named outright is not one to make room on.
                    if target.is_some() {
                        refused.preemption = None;
                    }
                    return Ok(Placed::Refused(refused));
                }
            }
        }
    };
    let worker = choice.node;
    placement::admit_node(connection, worker)?;
    records::ensure_capacity(
        connection,
        COUNT_ACTIVE_ON_WORKER,
        [worker],
        ACTIVE_CAPACITY,
        || {
            StoreError::quota_exceeded(format!(
                "worker runs {ACTIVE_CAPACITY} instances, the most it may"
            ))
        },
    )?;
    records::ensure_capacity(
        connection,
        COUNT_KEPT_ON_WORKER,
        [worker],
        KEPT_CAPACITY,
        || {
            StoreError::quota_exceeded(format!(
                "worker keeps {KEPT_CAPACITY} instances, the most it may; remove stopped ones"
            ))
        },
    )?;
    Ok(Placed::Worker(choice))
}

fn admit_creation(
    connection: &Connection,
    project: ProjectId,
    request: RequestId,
    spec: &InstanceSpec,
    worker: NodeId,
    fork: Option<CheckpointId>,
) -> Result<Option<RunIntent>> {
    if !workloads::launch_allowed(connection, request)? {
        return Err(StoreError::conflict(
            "replica launch was cancelled or superseded",
        ));
    }

    private_network::validate_attachment(connection, project, spec.private_network.as_ref())?;
    validate_placed_mounts(
        connection,
        project,
        spec.runtime,
        &spec.mounts,
        worker,
        fork,
    )?;
    workspaces::declarations::validate(connection, project, &spec.workspaces, &spec.mounts)?;
    let intent = get_intent(connection, request)?;
    if intent.as_ref().is_some_and(|intent| {
        intent.run.launch.egress != spec.egress.into()
            || intent.mounts != spec.mounts
            || intent.workspaces != spec.workspaces
            || intent.run.launch.placement != spec.placement
    }) {
        return Err(StoreError::conflict(
            "the instance differs from its pinned run request",
        ));
    }

    if intent
        .as_ref()
        .is_some_and(|intent| !matches!(intent.state, run::State::Pending { .. }))
    {
        return Err(StoreError::conflict("run request is already terminal"));
    }

    ensure_name_free(connection, project, request, &spec.name)?;
    if records::exists(connection, OPERATION_EXISTS, [request])? {
        return Err(receipts::reused());
    }
    Ok(intent)
}

// Whether something keeps what the request creates running for as long as it
// needs it.
fn has_owner(connection: &Connection, request: RequestId) -> Result<bool> {
    for query in [LAUNCH_PROJECT, POOL_PROJECT, FUNCTION_PROJECT] {
        if records::value::<ProjectId>(connection, query, [request])?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

// A new instance belongs to the project of what launched it: a run, a
// workload, a pool, a function, or the instance it replaces. Only an
// operator's direct creation takes the request's project.
fn launch_project(
    connection: &Connection,
    request: RequestId,
    replaces: Option<InstanceId>,
    explicit: Option<ProjectId>,
    scope: Scope,
) -> Result<ProjectId> {
    let mut derived = explicit;
    for query in [RUN_PROJECT, LAUNCH_PROJECT, POOL_PROJECT, FUNCTION_PROJECT] {
        if derived.is_some() {
            break;
        }

        derived = records::value(connection, query, [request])?;
    }

    if derived.is_none()
        && let Some(source) = replaces
    {
        derived = Some(instances::find(connection, source)?.project);
    }

    if let Some(derived) = derived
        && !projects::visible(connection, scope, derived)?
    {
        return Err(StoreError::conflict(
            "the launch belongs to another project",
        ));
    }

    Ok(derived
        .or_else(|| scope.project())
        .unwrap_or(ProjectId::DEFAULT))
}

#[cfg(test)]
mod tests;
