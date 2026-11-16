use rusqlite::{Connection, OptionalExtension, params};

use super::{
    ControllerStore, Creation, CreationLookup, INSTANCE_BY_CREATION, OPERATION_BY_REQUEST,
    Resource, StoreError, drain, egress, failure, find_creation, find_intent, job_groups, ledgers,
    pools, private_network, records, resolve_mounts, save_intent, templates, validate_mounts,
    workloads, workspaces,
};
use crate::{
    domain::{
        AttemptId, DesiredState, Instance, InstanceId, InstanceSpec, NamedCreation, NodeId,
        ObservedState, Operation, OperationId, OperationKind, OperationSource, OperationState,
        RequestId, RunSpec, StartupStage, restart::Control,
    },
    execution::ACTIVE_CAPACITY,
    placement::{self, Candidate},
    runs::{RunIntent, RunSource, RunStage, RunState},
};

const MAX_PENDING_RUNS: u64 = 128;

pub struct NewInstance<'a> {
    pub request: RequestId,

    pub spec: InstanceSpec,

    pub run: Option<NamedCreation>,

    pub(crate) placement: Placement<'a>,
}

impl<'a> NewInstance<'a> {
    pub fn new(request: RequestId, spec: InstanceSpec) -> Self {
        Self {
            request,
            spec,
            run: None,
            placement: Placement::Local,
        }
    }

    pub fn run(mut self, input: NamedCreation) -> Self {
        self.run = Some(input);
        self
    }

    pub fn on(mut self, worker: NodeId) -> Self {
        self.placement = Placement::Worker(worker);
        self
    }

    pub(crate) fn targeted(mut self, worker: NodeId, candidates: &'a [Candidate]) -> Self {
        self.placement = Placement::Targeted { worker, candidates };
        self
    }

    pub(crate) fn scheduled(mut self, candidates: &'a [Candidate]) -> Self {
        self.placement = Placement::Scheduled(candidates);
        self
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Placement<'a> {
    Local,

    Worker(NodeId),

    Targeted {
        worker: NodeId,
        candidates: &'a [Candidate],
    },

    Scheduled(&'a [Candidate]),
}

impl Placement<'_> {
    pub(crate) fn from_worker(worker: Option<NodeId>) -> Self {
        worker.map_or(Self::Local, Self::Worker)
    }

    fn target(self) -> Option<NodeId> {
        match self {
            Self::Worker(worker) | Self::Targeted { worker, .. } => Some(worker),
            Self::Local | Self::Scheduled(_) => None,
        }
    }

    fn candidates(&self) -> Option<&[Candidate]> {
        match *self {
            Self::Targeted { candidates, .. } | Self::Scheduled(candidates) => Some(candidates),
            Self::Local | Self::Worker(_) => None,
        }
    }
}

const OPERATION_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM operations WHERE request = ?1)";

const NAME_IN_USE: &str = "
    SELECT EXISTS(SELECT 1 FROM instances WHERE name = ?1)
        OR EXISTS(SELECT 1 FROM run_intents WHERE name = ?1)";

const ACTIVE_ON_WORKER: &str = "
    SELECT COUNT(*) FROM instances
    WHERE json_extract(record, '$.worker') = ?1
        AND json_extract(record, '$.observed.kind') <> 'removed'";

const LOCAL_INSTANCES: &str = "
    SELECT EXISTS(
        SELECT 1 FROM instances
        WHERE json_extract(record, '$.worker') IS NULL
            AND json_extract(record, '$.observed.kind') <> 'removed'
    )";

impl ControllerStore {
    pub fn get_run_intent(&self, request: RequestId) -> Result<Option<RunIntent>, StoreError> {
        find_intent(&self.connection, request)
    }

    pub fn get_creation(&self, request: RequestId) -> Result<Option<Creation>, StoreError> {
        let tx = self.connection.snapshot()?;
        let Some(instance) = records::get(&tx, INSTANCE_BY_CREATION, [request])? else {
            return Ok(None);
        };
        let operation: String = tx.query_row(OPERATION_BY_REQUEST, [request], |row| row.get(0))?;
        Ok(Some(Creation {
            instance,
            operation: records::decode(&operation)?,
        }))
    }

    pub fn begin_run(
        &mut self,
        request: RequestId,
        run: RunSpec,
        source: RunSource,
    ) -> Result<RunIntent, StoreError> {
        self.begin_run_on(request, run, source, None)
    }

    pub(crate) fn begin_run_on(
        &mut self,
        request: RequestId,
        run: RunSpec,
        source: RunSource,
        worker: Option<NodeId>,
    ) -> Result<RunIntent, StoreError> {
        let tx = self.connection.write()?;
        if let Some(old) = find_intent(&tx, request)? {
            if old.run != run || old.worker != worker {
                return Err(StoreError::Conflict(
                    "request ID was already used with different creation input".to_owned(),
                ));
            }
            return Ok(old);
        }

        egress::validate_selection(&tx, run.launch.egress)?;
        if let Some((accepted_run, accepted_source)) = pools::launch_source(&tx, request)? {
            if run != accepted_run || source != accepted_source {
                return Err(StoreError::Conflict(
                    "pool launch does not match its pinned environment".into(),
                ));
            }
        } else {
            templates::admit_source(&tx, &source)?;
        }

        if let Some(node) = worker {
            drain::admit(&tx, node)?;
            failure::admit(&tx, node)?;
        }

        if records::exists(&tx, OPERATION_EXISTS, [request])? {
            return Err(StoreError::Conflict(
                "request ID was already used for another action".to_owned(),
            ));
        }

        if records::exists(&tx, NAME_IN_USE, [&run.name])? {
            return Err(StoreError::Conflict(format!(
                "instance name is already in use: {}",
                run.name
            )));
        }

        records::ensure_capacity(
            &tx,
            "SELECT COUNT(*) FROM run_intents WHERE name IS NOT NULL",
            [],
            MAX_PENDING_RUNS,
            StoreError::Busy("pending run queue is full"),
        )?;

        ledgers::check(&tx, &run.launch.ledgers)?;
        let intent = RunIntent {
            workspaces: workspaces::declarations::resolve(&tx, &run.launch.workspaces)?,
            worker,
            mounts: resolve_mounts(&tx, &run.launch.mounts)?,
            request_id: request,
            run,
            source,
            state: RunState::Pending {
                stage: RunStage::Queued,
            },
        };
        tx.execute(
            "INSERT INTO run_intents (request, name, record) VALUES (?1, ?2, ?3)",
            params![request, intent.run.name, records::encode(&intent)?],
        )?;
        tx.commit()?;
        Ok(intent)
    }

    pub fn list_pending_runs(&self) -> Result<Vec<RunIntent>, StoreError> {
        records::list(
            &self.connection,
            "SELECT record FROM run_intents WHERE name IS NOT NULL ORDER BY rowid",
            [],
        )
    }

    pub fn advance_run(
        &mut self,
        request: RequestId,
        state: RunState,
    ) -> Result<RunIntent, StoreError> {
        let tx = self.connection.write()?;
        let mut intent = find_intent(&tx, request)?
            .ok_or_else(|| StoreError::not_found(Resource::Run, request.to_string()))?;
        if !matches!(intent.state, RunState::Pending { .. }) {
            return Ok(intent);
        }

        if intent.state != state {
            intent.state = state;
            save_intent(&tx, &intent)?;
        }

        tx.commit()?;
        Ok(intent)
    }

    pub fn cancel_run(&mut self, request: RequestId) -> Result<RunIntent, StoreError> {
        let intent = self
            .get_run_intent(request)?
            .ok_or_else(|| StoreError::not_found(Resource::Run, request.to_string()))?;
        match intent.state {
            RunState::Pending { .. } => self.advance_run(request, RunState::Cancelled),
            RunState::Cancelled => Ok(intent),
            RunState::Created { instance } => Err(StoreError::Conflict(format!(
                "run request already created instance {instance}; use stop on that instance"
            ))),
            RunState::Failed { .. } => Err(StoreError::Conflict(
                "run request already failed".to_owned(),
            )),
        }
    }

    pub fn replay_create_instance(
        &self,
        request: RequestId,
        spec: &InstanceSpec,
    ) -> Result<Option<Creation>, StoreError> {
        find_creation(&self.connection, request, CreationLookup::Resolved(spec))
    }

    pub fn replay_create_run(
        &self,
        request: RequestId,
        input: &RunSpec,
    ) -> Result<Option<Creation>, StoreError> {
        find_creation(&self.connection, request, CreationLookup::Named(input))
    }

    pub fn create_instance(&mut self, new: NewInstance<'_>) -> Result<Creation, StoreError> {
        let NewInstance {
            request,
            mut spec,
            run: input,
            placement,
        } = new;
        let target = placement.target();
        let candidates = placement.candidates();
        let status = self.connection.status();
        let several = status.voters.len() + status.learners.len() > 1;
        let tx = self.connection.write()?;
        ledgers::pin(&tx, &mut spec.ledgers)?;
        let lookup = match &input {
            Some(input) => CreationLookup::Named(&input.run),
            None => CreationLookup::Resolved(&spec),
        };
        if let Some(creation) = find_creation(&tx, request, lookup)? {
            if (candidates.is_none() || target.is_some()) && creation.instance.worker != target {
                return Err(StoreError::Conflict(
                    "request ID was already used for another worker".into(),
                ));
            }
            return Ok(creation);
        }

        if input
            .as_ref()
            .is_some_and(|input| input.run.launch.egress != spec.egress)
        {
            return Err(StoreError::Conflict(
                "resolved egress differs from its creation input".into(),
            ));
        }

        egress::validate_selection(&tx, spec.egress)?;
        if target.is_some() {
            validate_mounts(&tx, &spec.mounts, target)?;
        }

        let worker = match candidates {
            Some(candidates) => Some(placement::select(
                &tx,
                request,
                &spec,
                candidates
                    .iter()
                    .filter(|candidate| target.is_none_or(|node| candidate.node == node)),
            )?),
            None => target,
        };
        // Local execution belongs to one controller's host, which a new
        // leader cannot reach; it would launch the instance a second time.
        if worker.is_none() && several {
            return Err(StoreError::Conflict(
                "local execution needs a single controller; place the workload on an enrolled worker"
                    .into(),
            ));
        }

        if let Some(node) = worker {
            drain::admit(&tx, node)?;
            failure::admit(&tx, node)?;
            records::ensure_capacity(
                &tx,
                ACTIVE_ON_WORKER,
                [node],
                ACTIVE_CAPACITY as u64,
                StoreError::Busy(
                    "worker accepted-instance capacity reached; remove stopped instances before adding work",
                ),
            )?;
        }

        if !workloads::launch_allowed(&tx, request)? {
            return Err(StoreError::Conflict(
                "replica launch was cancelled or superseded".into(),
            ));
        }

        private_network::validate_attachment(&tx, spec.private_network.as_ref())?;
        if target.is_none() {
            validate_mounts(&tx, &spec.mounts, worker)?;
        }

        workspaces::declarations::validate(&tx, &spec.workspaces, &spec.mounts)?;
        let intent = find_intent(&tx, request)?;
        if intent.as_ref().is_some_and(|intent| {
            intent.run.launch.egress != spec.egress
                || intent.mounts != spec.mounts
                || intent.workspaces != spec.workspaces
                || intent.worker != worker
        }) {
            return Err(StoreError::Conflict(
                "instance storage differs from its pinned run request".into(),
            ));
        }

        if intent
            .as_ref()
            .is_some_and(|intent| !matches!(intent.state, RunState::Pending { .. }))
        {
            return Err(StoreError::Conflict(
                "run request is already terminal".to_owned(),
            ));
        }

        if tx
            .query_row(
                "SELECT request FROM run_intents WHERE name = ?1",
                [&spec.name],
                |row| row.get::<_, RequestId>(0),
            )
            .optional()?
            .is_some_and(|owner| owner != request)
        {
            return Err(StoreError::Conflict(format!(
                "instance name is already in use: {}",
                spec.name
            )));
        }

        if records::exists(
            &tx,
            "SELECT EXISTS(SELECT 1 FROM instances WHERE name = ?1)",
            [&spec.name],
        )? {
            return Err(StoreError::Conflict(format!(
                "instance name is already in use: {}",
                spec.name
            )));
        }

        if records::exists(&tx, OPERATION_EXISTS, [request])? {
            return Err(StoreError::Conflict(
                "request ID was already used for another action".to_owned(),
            ));
        }

        let mut instance = Instance {
            startup_workspaces: Vec::new(),
            job_group: job_groups::group_for_launch(&tx, request)?,
            worker,
            publisher: workloads::publisher(&tx, request)?,
            pruned_attempts: 0,
            restart: Control::new(spec.restart),
            completion: None,
            id: InstanceId::new(),
            attempt: AttemptId::new(),
            previous_attempt: None,
            spec,
            creation_input: input,
            desired: DesiredState::Running,
            observed: ObservedState::Pending {
                stage: StartupStage::Admission,
                reason: None,
            },
            operation: OperationId::new(),
        };
        let operation = Operation {
            source: OperationSource::Operator,
            id: instance.operation,
            request,
            instance: instance.id,
            attempt: Some(instance.attempt),
            action: OperationKind::Create,
            state: OperationState::Pending,
        };
        tx.execute(
            "INSERT INTO instances (id, name, creation_request, record) VALUES (?1, ?2, ?3, ?4)",
            params![
                instance.id,
                instance.spec.name,
                request,
                records::encode(&instance)?
            ],
        )?;
        tx.execute(
            "INSERT INTO operations (id, request, record) VALUES (?1, ?2, ?3)",
            params![operation.id, request, records::encode(&operation)?],
        )?;
        workspaces::declarations::create(&tx, &mut instance)?;
        tx.execute(
            "UPDATE instances SET record = ?1 WHERE id = ?2",
            params![records::encode(&instance)?, instance.id],
        )?;
        if let Some(mut intent) = intent {
            intent.state = RunState::Created {
                instance: instance.id,
            };
            save_intent(&tx, &intent)?;
        }

        tx.commit()?;
        Ok(Creation {
            instance,
            operation,
        })
    }
}

pub(crate) fn has_local_instances(connection: &Connection) -> Result<bool, StoreError> {
    records::exists(connection, LOCAL_INSTANCES, [])
}
