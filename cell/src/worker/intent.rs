//! The runtime consumes accepted intent and reports facts to its owner.

use std::io;

use crate::{
    domain::{Attempt, AttemptId, Instance, InstanceId, ObservedState},
    logs::RetainedLog,
    store::{ControllerStore, StoreError, WorkerJournal},
};

/// State required to reconcile a VM, without granting controller authority.
pub trait IntentStore {
    /// Resolve only an accepted current application attempt. Remote runtimes
    /// must supply their own authenticated controller delivery implementation.
    fn launch_environment(
        &self,
        instance: &Instance,
        _key: Option<&crate::secrets::HostKey>,
    ) -> io::Result<Option<crate::secrets::LaunchEnvironment>> {
        if instance.spec.secret_environment.is_empty() {
            Ok(None)
        } else {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "this runtime cannot deliver managed secret environments",
            ))
        }
    }
    /// A helper with unproven termination still owns the application disk.
    fn management_busy(&self, _id: InstanceId) -> io::Result<bool> {
        Ok(false)
    }
    /// Retained execution intent assigned to this runtime.
    fn instances(&self) -> io::Result<Vec<Instance>>;
    /// Current local projection after recording an observation.
    fn instance(&self, id: InstanceId) -> io::Result<Instance>;
    /// Accepted attempts whose resources still belong to this instance.
    fn attempts(&self, id: InstanceId) -> io::Result<Vec<Attempt>>;
    /// Record an observation only for the accepted current attempt.
    fn observe(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        state: ObservedState,
    ) -> io::Result<()>;
    /// Request automatic removal with bounded completion logs. Return true only
    /// when the authoritative owner has committed the removal intent.
    fn complete(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &RetainedLog,
        serial: &RetainedLog,
    ) -> io::Result<bool>;
}

impl IntentStore for ControllerStore {
    fn launch_environment(
        &self,
        instance: &Instance,
        key: Option<&crate::secrets::HostKey>,
    ) -> io::Result<Option<crate::secrets::LaunchEnvironment>> {
        if instance.spec.secret_environment.is_empty() {
            return Ok(None);
        }
        let accepted = self
            .get(&instance.id.to_string())
            .map_err(io::Error::other)?;
        if accepted.attempt != instance.attempt
            || accepted.spec != instance.spec
            || accepted.worker.is_some()
            || accepted.desired != crate::domain::DesiredState::Running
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
