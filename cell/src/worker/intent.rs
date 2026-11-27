use std::{num::NonZeroU64, path::PathBuf};

use cell_egress::grants::{Handle, Scope};
use cell_host::secret::{HostKey, LaunchEnvironment};
use cell_model::{
    Attempt, AttemptId, DesiredState, Instance, InstanceId, NodeId, ObservedState,
    checkpoint::{RestoreSource, State},
    logs::RetainedLog,
    time::UnixMillis,
    worker::WorkerRecord,
};

use crate::{
    error::{Error, Result},
    store::{ControllerStore, WorkerJournal},
};

pub trait IntentStore {
    fn accepted_command(&self, _instance: &Instance) -> Result<NonZeroU64> {
        Err(Error::unsupported(
            "this runtime has no enrolled command sequence",
        ))
    }

    fn restricted_authority(&self) -> Option<PathBuf> {
        None
    }

    fn finish_egress(&mut self, _owner: Scope, _proof: Option<WorkerRecord>) -> Result<()> {
        Err(Error::unsupported(
            "this runtime cannot confirm restricted network cleanup",
        ))
    }

    fn launch_egress_grant(&mut self, _instance: &Instance, _node: NodeId) -> Result<Handle> {
        Err(Error::unsupported(
            "this runtime cannot issue restricted network grants",
        ))
    }

    fn template_source(&self, _instance: InstanceId) -> Result<Option<cell_model::TemplateId>> {
        Ok(None)
    }

    fn checkpoint_capture_pending(&self, _instance: InstanceId) -> Result<bool> {
        Ok(false)
    }

    fn checkpoint_restore_source(
        &self,
        _instance: InstanceId,
        _attempt: AttemptId,
    ) -> Result<Option<RestoreSource>> {
        Ok(None)
    }

    fn launch_environment(
        &self,
        instance: &Instance,
        _key: Option<&HostKey>,
    ) -> Result<Option<LaunchEnvironment>> {
        if instance.spec.secret_environment.is_empty() {
            Ok(None)
        } else {
            Err(Error::unsupported(
                "this runtime cannot deliver managed secret environments",
            ))
        }
    }

    fn management_busy(&self, _id: InstanceId) -> Result<bool> {
        Ok(false)
    }

    fn instances(&self) -> Result<Vec<Instance>>;

    fn instance(&self, id: InstanceId) -> Result<Instance>;

    fn attempts(&self, id: InstanceId) -> Result<Vec<Attempt>>;

    fn observe(&mut self, id: InstanceId, attempt: AttemptId, state: ObservedState) -> Result<()>;

    fn complete(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &RetainedLog,
        serial: &RetainedLog,
    ) -> Result<bool>;
}

impl IntentStore for ControllerStore {
    fn finish_egress(&mut self, owner: Scope, _proof: Option<WorkerRecord>) -> Result<()> {
        let now = i64::try_from(UnixMillis::now().as_ms())?;
        Ok(ControllerStore::confirm_egress_termination(
            self, &owner, now,
        )?)
    }

    fn launch_egress_grant(&mut self, instance: &Instance, node: NodeId) -> Result<Handle> {
        let accepted = self.find_instance(instance.id)?;
        if accepted.attempt != instance.attempt
            || accepted.spec != instance.spec
            || accepted.worker.is_some()
        {
            return Err(Error::denied(
                "network handoff requires the accepted local attempt",
            ));
        }

        let scope = Scope {
            cluster: None,
            node,
            instance: instance.id,
            attempt: instance.attempt,
        };
        let now = i64::try_from(UnixMillis::now().as_ms())?;
        let grant = self.ensure_egress_grant(scope, now)?;
        Ok(Handle {
            grant: grant.id,
            scope: grant.scope,
        })
    }

    fn template_source(&self, instance: InstanceId) -> Result<Option<cell_model::TemplateId>> {
        self.get_template_launch_source(instance)
            .map_err(Error::from)
    }

    fn checkpoint_capture_pending(&self, instance: InstanceId) -> Result<bool> {
        Ok(self
            .list_checkpoints()?
            .iter()
            .any(|record| record.instance == instance && matches!(record.state, State::Creating)))
    }

    fn checkpoint_restore_source(
        &self,
        instance: InstanceId,
        attempt: AttemptId,
    ) -> Result<Option<RestoreSource>> {
        self.checkpoint_restore(instance, attempt)
            .map_err(Error::from)
    }

    fn launch_environment(
        &self,
        instance: &Instance,
        key: Option<&HostKey>,
    ) -> Result<Option<LaunchEnvironment>> {
        if instance.spec.secret_environment.is_empty() {
            return Ok(None);
        }

        let accepted = self.find_instance(instance.id)?;
        if accepted.attempt != instance.attempt
            || accepted.spec != instance.spec
            || accepted.worker.is_some()
            || accepted.desired != DesiredState::Running
        {
            return Err(Error::denied(
                "secret handoff requires the accepted current local attempt",
            ));
        }
        self.resolve_secret_environment(
            key,
            &accepted.spec.secret_environment,
            &accepted.spec.environment,
            &accepted.spec.argv,
            &accepted.spec.process,
        )
        .map(Some)
        .map_err(Error::from)
    }

    fn instances(&self) -> Result<Vec<Instance>> {
        self.list_instances()
            .map(|all| all.into_iter().filter(|i| i.worker.is_none()).collect())
            .map_err(Error::from)
    }

    fn instance(&self, id: InstanceId) -> Result<Instance> {
        self.find_instance(id).map_err(Error::from)
    }

    fn attempts(&self, id: InstanceId) -> Result<Vec<Attempt>> {
        self.list_execution_attempts(id).map_err(Error::from)
    }

    fn observe(&mut self, id: InstanceId, attempt: AttemptId, state: ObservedState) -> Result<()> {
        self.observe_instance(id, attempt, state)
            .map(|_| ())
            .map_err(Error::from)
    }

    fn complete(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &RetainedLog,
        serial: &RetainedLog,
    ) -> Result<bool> {
        self.begin_auto_remove(id, attempt, application, serial)
            .map_err(Error::from)
    }
}

impl IntentStore for WorkerJournal {
    fn accepted_command(&self, instance: &Instance) -> Result<NonZeroU64> {
        Ok(self.accepted_execution_command(instance)?)
    }

    fn management_busy(&self, id: InstanceId) -> Result<bool> {
        Ok(WorkerJournal::management_busy(self, id)?)
    }

    fn instances(&self) -> Result<Vec<Instance>> {
        Ok(self.list_execution_instances()?)
    }

    fn instance(&self, id: InstanceId) -> Result<Instance> {
        Ok(self.find_execution_instance(id)?)
    }

    fn attempts(&self, id: InstanceId) -> Result<Vec<Attempt>> {
        Ok(self.list_execution_attempts(id)?)
    }

    fn observe(&mut self, id: InstanceId, attempt: AttemptId, state: ObservedState) -> Result<()> {
        Ok(self.observe_execution(id, attempt, state)?)
    }

    fn complete(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &RetainedLog,
        serial: &RetainedLog,
    ) -> Result<bool> {
        self.complete_execution(id, attempt, application, serial)?;
        Ok(false)
    }
}
