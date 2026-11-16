use std::{
    io,
    num::NonZeroU64,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

use crate::{
    checkpoint::{RestoreSource, State},
    domain::{
        Attempt, AttemptId, DesiredState, Instance, InstanceId, NodeId, ObservedState, WorkerRecord,
    },
    egress::grants::{Handle, Scope},
    error::BoundaryError,
    host,
    logs::RetainedLog,
    secrets::{HostKey, LaunchEnvironment},
    store::{ControllerStore, StoreError, WorkerJournal},
};

pub trait IntentStore {
    fn accepted_command(&self, _instance: &Instance) -> io::Result<NonZeroU64> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "this runtime has no enrolled command sequence",
        ))
    }

    fn restricted_authority(&self) -> Option<PathBuf> {
        None
    }

    fn finish_egress(&mut self, _owner: Scope, _proof: Option<WorkerRecord>) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "this runtime cannot confirm restricted network cleanup",
        ))
    }

    fn launch_egress_grant(&mut self, _instance: &Instance, _node: NodeId) -> io::Result<Handle> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "this runtime cannot issue restricted network grants",
        ))
    }

    fn template_source(&self, _instance: InstanceId) -> io::Result<Option<uuid::Uuid>> {
        Ok(None)
    }

    fn checkpoint_capture_pending(&self, _instance: InstanceId) -> io::Result<bool> {
        Ok(false)
    }

    fn checkpoint_restore_source(
        &self,
        _instance: InstanceId,
        _attempt: AttemptId,
    ) -> io::Result<Option<RestoreSource>> {
        Ok(None)
    }

    fn launch_environment(
        &self,
        instance: &Instance,
        _key: Option<&HostKey>,
    ) -> io::Result<Option<LaunchEnvironment>> {
        if instance.spec.secret_environment.is_empty() {
            Ok(None)
        } else {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "this runtime cannot deliver managed secret environments",
            ))
        }
    }

    fn management_busy(&self, _id: InstanceId) -> io::Result<bool> {
        Ok(false)
    }

    fn instances(&self) -> io::Result<Vec<Instance>>;

    fn instance(&self, id: InstanceId) -> io::Result<Instance>;

    fn attempts(&self, id: InstanceId) -> io::Result<Vec<Attempt>>;

    fn observe(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        state: ObservedState,
    ) -> io::Result<()>;

    fn complete(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &RetainedLog,
        serial: &RetainedLog,
    ) -> io::Result<bool>;
}

impl IntentStore for ControllerStore {
    fn finish_egress(&mut self, owner: Scope, _proof: Option<WorkerRecord>) -> io::Result<()> {
        let now = i64::try_from(host::unix_millis()?).map_err(io::Error::other)?;
        ControllerStore::confirm_egress_termination(self, &owner, now).map_err(io::Error::other)
    }

    fn launch_egress_grant(&mut self, instance: &Instance, node: NodeId) -> io::Result<Handle> {
        let accepted = self
            .get(&instance.id.to_string())
            .map_err(io::Error::other)?;
        if accepted.attempt != instance.attempt
            || accepted.spec != instance.spec
            || accepted.worker.is_some()
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "network handoff requires the accepted local attempt",
            ));
        }

        let scope = Scope {
            cluster: None,
            node,
            instance: instance.id,
            attempt: instance.attempt,
        };
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(io::Error::other)?;
        let now = i64::try_from(now.as_millis()).map_err(io::Error::other)?;
        let grant = self
            .ensure_egress_grant(scope, now)
            .map_err(|error| BoundaryError::from(error).into_io())?;
        Ok(Handle {
            grant: grant.id,
            scope: grant.scope,
        })
    }

    fn template_source(&self, instance: InstanceId) -> io::Result<Option<uuid::Uuid>> {
        self.template_launch_source(instance)
            .map_err(io::Error::other)
    }

    fn checkpoint_capture_pending(&self, instance: InstanceId) -> io::Result<bool> {
        Ok(self
            .checkpoints()
            .map_err(io::Error::other)?
            .iter()
            .any(|record| record.instance == instance && matches!(record.state, State::Creating)))
    }

    fn checkpoint_restore_source(
        &self,
        instance: InstanceId,
        attempt: AttemptId,
    ) -> io::Result<Option<RestoreSource>> {
        self.checkpoint_restore(instance, attempt)
            .map_err(io::Error::other)
    }

    fn launch_environment(
        &self,
        instance: &Instance,
        key: Option<&HostKey>,
    ) -> io::Result<Option<LaunchEnvironment>> {
        if instance.spec.secret_environment.is_empty() {
            return Ok(None);
        }

        let accepted = self
            .get(&instance.id.to_string())
            .map_err(io::Error::other)?;
        if accepted.attempt != instance.attempt
            || accepted.spec != instance.spec
            || accepted.worker.is_some()
            || accepted.desired != DesiredState::Running
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "secret handoff requires the accepted current local attempt",
            ));
        }
        self.resolve_secret_environment(
            key,
            &accepted.spec.secret_environment,
            &accepted.spec.env,
            &accepted.spec.argv,
            &accepted.spec.process,
        )
        .map(Some)
        .map_err(|error| match error {
            StoreError::Busy(reason) => io::Error::new(io::ErrorKind::WouldBlock, reason),
            error => io::Error::other(error),
        })
    }

    fn instances(&self) -> io::Result<Vec<Instance>> {
        self.list()
            .map(|all| all.into_iter().filter(|i| i.worker.is_none()).collect())
            .map_err(io::Error::other)
    }

    fn instance(&self, id: InstanceId) -> io::Result<Instance> {
        self.get(&id.to_string()).map_err(io::Error::other)
    }

    fn attempts(&self, id: InstanceId) -> io::Result<Vec<Attempt>> {
        ControllerStore::execution_attempts(self, id).map_err(io::Error::other)
    }

    fn observe(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        state: ObservedState,
    ) -> io::Result<()> {
        ControllerStore::observe(self, id, attempt, state)
            .map(|_| ())
            .map_err(io::Error::other)
    }

    fn complete(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &RetainedLog,
        serial: &RetainedLog,
    ) -> io::Result<bool> {
        self.begin_auto_remove(id, attempt, application, serial)
            .map_err(io::Error::other)
    }
}

impl IntentStore for WorkerJournal {
    fn accepted_command(&self, instance: &Instance) -> io::Result<NonZeroU64> {
        self.accepted_execution_command(instance)
    }

    fn management_busy(&self, id: InstanceId) -> io::Result<bool> {
        WorkerJournal::management_busy(self, id)
    }

    fn instances(&self) -> io::Result<Vec<Instance>> {
        self.execution_instances()
    }

    fn instance(&self, id: InstanceId) -> io::Result<Instance> {
        self.execution_instance(id)
    }

    fn attempts(&self, id: InstanceId) -> io::Result<Vec<Attempt>> {
        self.execution_attempts(id)
    }

    fn observe(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        state: ObservedState,
    ) -> io::Result<()> {
        self.observe_execution(id, attempt, state)
    }

    fn complete(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &RetainedLog,
        serial: &RetainedLog,
    ) -> io::Result<bool> {
        self.complete_execution(id, attempt, application, serial)?;
        Ok(false)
    }
}
