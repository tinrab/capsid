//! Session checkpoints.

use super::Owners;
use crate::{
    api::{Action, ApiError, encode},
    checkpoint::{State, quota},
    domain::{DesiredState, OperationKind},
    host,
    supervisor::SupervisorConfig,
    worker::IntentStore,
};
use axum::http::StatusCode;
use serde_json::Value;
use std::io;

pub(super) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value, ApiError> {
    let Owners {
        root,
        worker,
        store,
        management,
        ..
    } = owners;
    match action {
        Action::CheckpointCreate(request) => {
            if let Some(record) = store.checkpoint_create_replay(&request)? {
                return encode(record);
            }
            let instance = store.get(&request.instance)?;
            store.pool_access(instance.id, true)?;
            if management.busy(instance.id) || store.management_busy(instance.id)? {
                return Err(ApiError(
                    StatusCode::CONFLICT,
                    "instance is owned by a file-management operation".into(),
                ));
            }
            encode(store.create_checkpoint(&request)?)
        }
        Action::Checkpoints => encode(
            store
                .checkpoints()?
                .into_iter()
                .filter(|record| !matches!(record.state, State::Deleted))
                .collect::<Vec<_>>(),
        ),
        Action::Checkpoint(target) => encode(store.checkpoint(&target)?),
        Action::CheckpointRestore(target, request) => {
            let checkpoint = store.checkpoint_restore_target(&target, request.request_id)?;
            let instance = store.get(&checkpoint.instance.to_string())?;
            if let Some(operation) = store.operation_for_request(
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
                return Err(ApiError(
                    StatusCode::CONFLICT,
                    "instance is owned by another lifecycle operation".into(),
                ));
            }
            if instance.desired != DesiredState::Stopped || !worker.restart_ready(&instance)? {
                return Err(ApiError(
                    StatusCode::CONFLICT,
                    "restore requires a stopped instance with confirmed VMM termination".into(),
                ));
            }
            let manifest = checkpoint.manifest.as_ref().ok_or_else(|| {
                ApiError(
                    StatusCode::CONFLICT,
                    "checkpoint has no complete manifest".into(),
                )
            })?;
            let config: SupervisorConfig = host::read_json(
                &root
                    .join("attempts")
                    .join(checkpoint.source_attempt.to_string())
                    .join("supervisor.json"),
            )?;
            manifest.verify(root, &config.runtime.firecracker()?.firecracker)?;
            quota::reserve(root, manifest.stored_bytes())?;
            worker.admit_restart(&instance, &store.list()?)?;
            let checkpoint = store.restore_checkpoint(&target, request.request_id)?;
            worker.reserve_attempt(&store.get(&instance.id.to_string())?)?;
            let operation = store
                .operation_for_request(request.request_id, instance.id, OperationKind::Start)?
                .ok_or_else(|| {
                    io::Error::other("accepted restore is missing its lifecycle receipt")
                })?;
            encode(serde_json::json!({"checkpoint":checkpoint,"operation":operation}))
        }
        Action::CheckpointRemove(target, request) => {
            let record = store.checkpoint_remove_target(&target, request.request_id)?;
            if !matches!(record.state, State::Deleted) {
                let instance = store.get(&record.instance.to_string())?;
                if record.restores.contains(&instance.attempt)
                    && !worker.instance_terminated(&instance)?
                {
                    return Err(ApiError(
                        StatusCode::CONFLICT,
                        "restored VM still owns checkpoint inputs".into(),
                    ));
                }
            }
            encode(store.remove_checkpoint(&target, request.request_id)?)
        }
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
