//! Filesystem templates.

use super::Owners;
use crate::{
    api::{Action, ApiError, encode},
    domain::{DesiredState, ObservedState},
    storage::ArtifactCache,
    store::StoreError,
    template::{State, files},
    worker::IntentStore,
};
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
        Action::TemplateCreate(request) => {
            if let Some(record) = store.template_create_replay(&request)? {
                return encode(store.inspect_template(&record.id.to_string())?);
            }
            let instance = store.get(&request.instance)?;
            store.pool_access(instance.id, true)?;
            if instance.worker.is_some()
                || instance.desired != DesiredState::Stopped
                || !matches!(instance.observed, ObservedState::Stopped { .. })
            {
                return Err(StoreError::Conflict(
                    "template capture requires an explicitly stopped local standalone source"
                        .into(),
                )
                .into());
            }
            if management.busy(instance.id) || store.management_busy(instance.id)? {
                return Err(io::Error::new(io::ErrorKind::WouldBlock, "template source still has a file-management owner; wait for its operation to finish").into());
            }
            if !worker.restart_ready(&instance)? {
                return Err(io::Error::new(io::ErrorKind::WouldBlock, "template source application termination is not confirmed; stop it and wait for cleanup").into());
            }
            let _cache = ArtifactCache::open(root).try_lock()?;
            let reservation = files::reservation(root, &instance.spec)?;
            let reserved = worker.reservations(&store.list()?, None)?
                + worker.auxiliary().ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::WouldBlock,
                        "template capture is waiting for shared storage reservations",
                    )
                })?;
            files::headroom(root, reservation.saturating_add(reserved.disk_bytes))?;
            let record = store.create_template(&request, reservation)?;
            encode(store.inspect_template(&record.id.to_string())?)
        }
        Action::Templates => {
            let mut values = Vec::new();
            for record in store.templates()? {
                if record.state != State::Deleted {
                    values.push(store.inspect_template(&record.id.to_string())?);
                }
            }
            encode(values)
        }
        Action::Template(target) => encode(store.inspect_template(&target)?),
        Action::TemplateRemove(target, request) => {
            let record = store.remove_template(&target, request.request_id)?;
            encode(store.inspect_template(&record.id.to_string())?)
        }
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
