//! Accepted run acquisition and instance creation transactions.

use super::*;

impl ControllerStore {
    /// Inspect a durable pre-instance launch request without resolving its source.
    pub fn run_intent(&self, request: RequestId) -> Result<Option<RunIntent>, StoreError> {
        find_intent(&self.connection, request)
    }

    /// Read a committed creation by its request ID, including removed tombstones.
    pub fn creation(&self, request: RequestId) -> Result<Option<Creation>, StoreError> {
        let record = self
            .connection
            .query_row(
                "SELECT record FROM instances WHERE creation_request=?1",
                [request.to_string()],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        let Some(record) = record else {
            return Ok(None);
        };
        let instance: Instance = serde_json::from_str(&record)?;
        let operation = self.connection.query_row(
            "SELECT record FROM operations WHERE request=?1",
            [request.to_string()],
            |row| row.get::<_, String>(0),
        )?;
        Ok(Some(Creation {
            instance,
            operation: serde_json::from_str(&operation)?,
        }))
    }

    /// Reserve the name and persist the original source choice before acquisition.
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
        worker: Option<crate::domain::NodeId>,
    ) -> Result<RunIntent, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old) = find_intent(&tx, request)? {
            if old.run != run || old.worker != worker {
                return Err(StoreError::Conflict(
                    "request ID was already used with different creation input".to_owned(),
                ));
            }
            return Ok(old);
        }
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
        if tx
            .query_row(
                "SELECT 1 FROM operations WHERE request=?1",
                [request.to_string()],
                |row| row.get::<_, u8>(0),
            )
            .optional()?
            .is_some()
        {
            return Err(StoreError::Conflict(
                "request ID was already used for another action".to_owned(),
            ));
        }
        if tx.query_row("SELECT 1 FROM instances WHERE name=?1 UNION ALL SELECT 1 FROM run_intents WHERE name=?1 LIMIT 1",[&run.name],|row|row.get::<_,u8>(0)).optional()?.is_some() {
            return Err(StoreError::Conflict(format!("instance name is already in use: {}",run.name)));
        }
        let pending: i64 = tx.query_row(
            "SELECT COUNT(*) FROM run_intents WHERE name IS NOT NULL",
            [],
            |row| row.get(0),
        )?;
        if pending >= 128 {
            return Err(StoreError::Busy("pending run queue is full"));
        }
        let intent = RunIntent {
            workspaces: workspaces::declarations::resolve(&tx, &run.workspaces)?,
            worker,
            prepared: None,
            mounts: resolve_mounts(&tx, &run.mounts)?,
            request_id: request,
            run,
            source,
            state: RunState::Pending {
                stage: RunStage::Queued,
            },
        };
        tx.execute(
            "INSERT INTO run_intents(request,name,record) VALUES(?1,?2,?3)",
            params![
                request.to_string(),
                intent.run.name,
                serde_json::to_string(&intent)?
            ],
        )?;
        tx.commit()?;
        Ok(intent)
    }

    /// Only live parent requests participate in reconciliation and cache roots.
    pub fn pending_runs(&self) -> Result<Vec<RunIntent>, StoreError> {
        let mut query = self
            .connection
            .prepare("SELECT record FROM run_intents WHERE name IS NOT NULL ORDER BY rowid")?;
        query
            .query_map([], |row| row.get::<_, String>(0))?
            .map(|row| serde_json::from_str(&row?).map_err(StoreError::from))
            .collect()
    }

    /// Persist child progress or a terminal failure without reviving terminal input.
    pub fn advance_run(
        &mut self,
        request: RequestId,
        state: RunState,
    ) -> Result<RunIntent, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut intent = find_intent(&tx, request)?
            .ok_or_else(|| StoreError::RunNotFound(request.to_string()))?;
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

    /// Cancel only before creation. Repeated cancellation returns its original result.
    pub fn cancel_run(&mut self, request: RequestId) -> Result<RunIntent, StoreError> {
        let intent = self
            .run_intent(request)?
            .ok_or_else(|| StoreError::RunNotFound(request.to_string()))?;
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

    /// Return an existing creation before checking whether its former artifacts
    /// are still available. A changed specification remains a request conflict.
    pub fn creation_for_request(
        &self,
        request: RequestId,
        spec: &InstanceSpec,
    ) -> Result<Option<Creation>, StoreError> {
        find_creation(&self.connection, request, CreationLookup::Resolved(spec))
    }

    /// Return a named-image creation without consulting current names or artifacts.
    pub fn creation_for_run(
        &self,
        request: RequestId,
        input: &RunSpec,
    ) -> Result<Option<Creation>, StoreError> {
        find_creation(&self.connection, request, CreationLookup::Named(input))
    }

    /// Persist creation before side effects. A retry returns the original identities.
    pub fn create(
        &mut self,
        request: RequestId,
        spec: InstanceSpec,
    ) -> Result<Creation, StoreError> {
        self.create_with_input(request, spec, None, None, None)
    }

    /// Persist a named request and its resolved snapshot in one transaction.
    pub fn create_run(
        &mut self,
        request: RequestId,
        input: NamedCreation,
        spec: InstanceSpec,
    ) -> Result<Creation, StoreError> {
        self.create_with_input(request, spec, Some(input), None, None)
    }

    pub(crate) fn create_on(
        &mut self,
        request: RequestId,
        spec: InstanceSpec,
        worker: Option<crate::domain::NodeId>,
    ) -> Result<Creation, StoreError> {
        self.create_with_input(request, spec, None, worker, None)
    }

    pub(crate) fn create_run_on(
        &mut self,
        request: RequestId,
        input: NamedCreation,
        spec: InstanceSpec,
        worker: Option<crate::domain::NodeId>,
    ) -> Result<Creation, StoreError> {
        self.create_with_input(request, spec, Some(input), worker, None)
    }

    /// Choose a worker and reserve its immutable instance limits in one commit.
    pub(crate) fn create_scheduled_run(
        &mut self,
        request: RequestId,
        input: NamedCreation,
        spec: InstanceSpec,
        candidates: &[crate::placement::Candidate],
    ) -> Result<Creation, StoreError> {
        self.create_with_input(request, spec, Some(input), None, Some(candidates))
    }

    fn create_with_input(
        &mut self,
        request: RequestId,
        spec: InstanceSpec,
        input: Option<NamedCreation>,
        worker: Option<crate::domain::NodeId>,
        candidates: Option<&[crate::placement::Candidate]>,
    ) -> Result<Creation, StoreError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let lookup = match &input {
            Some(input) => CreationLookup::Named(&input.run),
            None => CreationLookup::Resolved(&spec),
        };
        if let Some(creation) = find_creation(&transaction, request, lookup)? {
            if candidates.is_none() && creation.instance.worker != worker {
                return Err(StoreError::Conflict(
                    "request ID was already used for another worker".into(),
                ));
            }
            return Ok(creation);
        }
        let worker = match candidates {
            Some(candidates) => Some(crate::placement::select(
                &transaction,
                request,
                &spec,
                candidates,
            )?),
            None => worker,
        };
        if let Some(node) = worker {
            drain::admit(&transaction, node)?;
            failure::admit(&transaction, node)?;
            let active:i64=transaction.query_row("SELECT count(*) FROM instances WHERE json_extract(record,'$.worker')=?1 AND json_extract(record,'$.observed.kind')<>'removed'",[node.to_string()],|r|r.get(0))?;
            if active >= crate::execution::ACTIVE_CAPACITY {
                return Err(StoreError::Busy(
                    "worker accepted-instance capacity reached; remove stopped instances before adding work",
                ));
            }
        }
        if !workloads::launch_allowed(&transaction, request)? {
            return Err(StoreError::Conflict(
                "replica launch was cancelled or superseded".into(),
            ));
        }
        private_network::validate_attachment(&transaction, spec.private_network.as_ref())?;
        validate_mounts(&transaction, &spec.mounts, worker)?;
        workspaces::declarations::validate(&transaction, &spec.workspaces, &spec.mounts)?;
        let intent = find_intent(&transaction, request)?;
        if intent.as_ref().is_some_and(|intent| {
            intent.mounts != spec.mounts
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
        if transaction
            .query_row(
                "SELECT request FROM run_intents WHERE name=?1",
                [&spec.name],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .is_some_and(|owner| owner != request.to_string())
        {
            return Err(StoreError::Conflict(format!(
                "instance name is already in use: {}",
                spec.name
            )));
        }
        if transaction
            .query_row(
                "SELECT id FROM instances WHERE name=?1",
                [&spec.name],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .is_some()
        {
            return Err(StoreError::Conflict(format!(
                "instance name is already in use: {}",
                spec.name
            )));
        }
        if transaction
            .query_row(
                "SELECT id FROM operations WHERE request=?1",
                [request.to_string()],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .is_some()
        {
            return Err(StoreError::Conflict(
                "request ID was already used for another action".to_owned(),
            ));
        }
        let mut instance = Instance {
            startup_workspaces: Vec::new(),
            job_group: job_groups::group_for_launch(&transaction, request)?,
            worker,
            publisher: workloads::publisher(&transaction, request)?,
            pruned_attempts: 0,
            restart: crate::restart::Control::new(spec.restart),
            completion: None,
            id: InstanceId::new(),
            attempt: AttemptId::new(),
            previous_attempt: None,
            spec,
            creation_input: input,
            desired: DesiredState::Running,
            observed: ObservedState::Pending {
                stage: StartupStage::Admission,
            },
            operation: OperationId::new(),
        };
        let operation = Operation {
            source: crate::domain::OperationSource::Operator,
            id: instance.operation,
            request,
            instance: instance.id,
            attempt: Some(instance.attempt),
            action: OperationKind::Create,
            state: OperationState::Pending,
        };
        transaction.execute(
            "INSERT INTO instances (id, name, creation_request, record) VALUES (?1, ?2, ?3, ?4)",
            params![
                instance.id.to_string(),
                instance.spec.name,
                request.to_string(),
                serde_json::to_string(&instance)?
            ],
        )?;
        transaction.execute(
            "INSERT INTO operations (id, request, record) VALUES (?1, ?2, ?3)",
            params![
                operation.id.to_string(),
                request.to_string(),
                serde_json::to_string(&operation)?
            ],
        )?;
        workspaces::declarations::create(&transaction, &mut instance)?;
        transaction.execute(
            "UPDATE instances SET record=?1 WHERE id=?2",
            params![serde_json::to_string(&instance)?, instance.id.to_string()],
        )?;
        if let Some(mut intent) = intent {
            intent.state = RunState::Created {
                instance: instance.id,
            };
            save_intent(&transaction, &intent)?;
        }
        transaction.commit()?;
        Ok(Creation {
            instance,
            operation,
        })
    }
}
