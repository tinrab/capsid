//! The runtime consumes accepted intent and reports facts to its owner.

use std::io;

use crate::{
    domain::{Attempt, AttemptId, Instance, InstanceId, ObservedState},
    logs::RetainedLog,
    store::{ControllerStore, StoreError, WorkerJournal},
};

/// State required to reconcile a VM, without granting controller authority.
pub trait IntentStore {
    /// Current acknowledged-intent sequence for enrolled authority requests.
    fn accepted_command(&self, _instance: &Instance) -> io::Result<std::num::NonZeroU64> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "this runtime has no enrolled command sequence",
        ))
    }
    /// Restricted gateway authority endpoint, when this runtime has its own adapter.
    fn restricted_authority(&self) -> Option<std::path::PathBuf> {
        None
    }
    /// Confirm ledger cleanup only after local process/network termination proof.
    fn finish_egress(
        &mut self,
        _owner: crate::egress::grants::Scope,
        _proof: Option<crate::domain::WorkerRecord>,
    ) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "this runtime cannot confirm restricted network cleanup",
        ))
    }
    /// Resolve restricted access from accepted intent, never guest-supplied scope.
    fn launch_egress_grant(
        &mut self,
        _instance: &Instance,
        _node: crate::domain::NodeId,
    ) -> io::Result<crate::egress::grants::Handle> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "this runtime cannot issue restricted network grants",
        ))
    }
    /// Immutable template source used only when preparing a fresh private disk.
    fn template_source(&self, _instance: InstanceId) -> io::Result<Option<uuid::Uuid>> {
        Ok(None)
    }
    /// A source supervisor owns capture until files and VMM exit are observed.
    fn checkpoint_capture_pending(&self, _instance: InstanceId) -> io::Result<bool> {
        Ok(false)
    }
    /// Restore only an attempt allocated by the accepted controller transaction.
    fn checkpoint_restore_source(
        &self,
        _instance: InstanceId,
        _attempt: AttemptId,
    ) -> io::Result<Option<crate::checkpoint::RestoreSource>> {
        Ok(None)
    }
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
    fn finish_egress(
        &mut self,
        owner: crate::egress::grants::Scope,
        _proof: Option<crate::domain::WorkerRecord>,
    ) -> io::Result<()> {
        let now = i64::try_from(crate::host::unix_millis()?).map_err(io::Error::other)?;
        ControllerStore::confirm_egress_termination(self, &owner, now).map_err(io::Error::other)
    }
    fn launch_egress_grant(
        &mut self,
        instance: &Instance,
        node: crate::domain::NodeId,
    ) -> io::Result<crate::egress::grants::Handle> {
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
        let scope = crate::egress::grants::Scope {
            cluster: None,
            node,
            instance: instance.id,
            attempt: instance.attempt,
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(io::Error::other)?;
        let now = i64::try_from(now.as_millis()).map_err(io::Error::other)?;
        let grant = self
            .ensure_egress_grant(scope, now)
            .map_err(|error| crate::error::BoundaryError::from(error).into_io())?;
        Ok(crate::egress::grants::Handle {
            grant: grant.id,
            scope: grant.scope,
            generation: grant.generation,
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
            .any(|record| {
                record.instance == instance
                    && matches!(record.state, crate::checkpoint::State::Creating)
            }))
    }
    fn checkpoint_restore_source(
        &self,
        instance: InstanceId,
        attempt: AttemptId,
    ) -> io::Result<Option<crate::checkpoint::RestoreSource>> {
        self.checkpoint_restore(instance, attempt)
            .map_err(io::Error::other)
    }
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
    fn accepted_command(&self, instance: &Instance) -> io::Result<std::num::NonZeroU64> {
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
