use serde_json::Value;

use super::Owners;
use crate::{
    api::{Action, encode},
    checkpoint::{State, quota},
    domain::{DesiredState, OperationKind},
    error::{Error, Result},
    host::{self, StateLayout},
    store::PoolAccess,
    supervisor::SupervisorConfig,
    worker::IntentStore,
};

pub(crate) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value, Error> {
    let Owners {
        root,
        worker,
        store,
        management,
        ..
    } = owners;
    match action {
        Action::CheckpointCreate(request) => {
            if let Some(record) = store.replay_create_checkpoint(&request)? {
                return encode(record);
            }

            let instance = store.find_instance(&request.instance)?;
            store.pool_access(instance.id, PoolAccess::Lifecycle)?;
            if management.busy(instance.id) || store.management_busy(instance.id)? {
                return Err(Error::conflict(
                    "instance is owned by a file-management operation",
                ));
            }
            encode(store.create_checkpoint(&request)?)
        }
        Action::Checkpoints => encode(
            store
                .list_checkpoints()?
                .into_iter()
                .filter(|record| !matches!(record.state, State::Deleted))
                .collect::<Vec<_>>(),
        ),
        Action::Checkpoint(target) => encode(store.find_checkpoint(&target)?),
        Action::CheckpointRestore(target, request) => {
            let checkpoint = store.checkpoint_restore_target(&target, request.request_id)?;
            let instance = store.find_instance(checkpoint.instance)?;
            if let Some(operation) = store.get_operation_for_request(
                request.request_id,
                instance.id,
                OperationKind::Start,
            )? {
                let checkpoint = store.restore_checkpoint(&target, request.request_id)?;
                return encode(serde_json::json!({"checkpoint":checkpoint,"operation":operation}));
            }

            if management.busy(instance.id)
                || store.management_busy(instance.id)?
                || store.checkpoint_busy(instance.id)?
            {
                return Err(Error::conflict(
                    "instance is owned by another lifecycle operation",
                ));
            }

            if instance.desired != DesiredState::Stopped || !worker.restart_ready(&instance)? {
                return Err(Error::conflict(
                    "restore requires a stopped instance with confirmed VMM termination",
                ));
            }

            let manifest = checkpoint
                .manifest
                .as_ref()
                .ok_or_else(|| Error::conflict("checkpoint has no complete manifest"))?;
            let config: SupervisorConfig =
                host::read_json(&root.attempt(checkpoint.source_attempt).supervisor())?;
            manifest.verify(root, &config.runtime.firecracker()?.firecracker)?;
            quota::reserve(root, manifest.stored_bytes())?;
            worker.admit_restart(&instance, &store.list_instances()?)?;
            let checkpoint = store.restore_checkpoint(&target, request.request_id)?;
            worker.reserve_attempt(&store.find_instance(instance.id)?)?;
            let operation = store
                .get_operation_for_request(request.request_id, instance.id, OperationKind::Start)?
                .ok_or_else(|| {
                    Error::internal("accepted restore is missing its lifecycle receipt")
                })?;
            encode(serde_json::json!({"checkpoint":checkpoint,"operation":operation}))
        }
        Action::CheckpointRemove(target, request) => {
            let record = store.checkpoint_remove_target(&target, request.request_id)?;
            if !matches!(record.state, State::Deleted) {
                let instance = store.find_instance(record.instance)?;
                if record.restores.contains(&instance.attempt)
                    && !worker.instance_terminated(&instance)?
                {
                    return Err(Error::conflict("restored VM still owns checkpoint inputs"));
                }
            }
            encode(store.remove_checkpoint(&target, request.request_id)?)
        }
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
