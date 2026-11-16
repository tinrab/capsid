use std::io;

use serde_json::Value;

use super::Owners;
use crate::{
    api::{Action, Error, encode},
    domain::{DesiredState, ObservedState},
    storage::ArtifactCache,
    store::PoolAccess,
    template::{State, files},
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
        Action::TemplateCreate(request) => {
            if let Some(record) = store.replay_create_template(&request)? {
                return encode(store.inspect_template(record.id)?);
            }

            let instance = store.find_instance(&request.instance)?;
            store.pool_access(instance.id, PoolAccess::Lifecycle)?;
            if instance.worker.is_some()
                || instance.desired != DesiredState::Stopped
                || !matches!(instance.observed, ObservedState::Stopped { .. })
            {
                return Err(Error::conflict(
                    "template capture requires an explicitly stopped local standalone source",
                ));
            }

            if management.busy(instance.id) || store.management_busy(instance.id)? {
                return Err(io::Error::new(io::ErrorKind::WouldBlock, "template source still has a file-management owner; wait for its operation to finish").into());
            }

            if !worker.restart_ready(&instance)? {
                return Err(io::Error::new(io::ErrorKind::WouldBlock, "template source application termination is not confirmed; stop it and wait for cleanup").into());
            }

            let _cache = ArtifactCache::open(root).try_lock()?;
            let reservation = files::reservation(root, &instance.spec)?;
            let reserved = worker.reservations(&store.list_instances()?, None)?
                + worker.auxiliary().ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::WouldBlock,
                        "template capture is waiting for shared storage reservations",
                    )
                })?;
            files::headroom(root, reservation.saturating_add(reserved.disk_bytes))?;
            let record = store.create_template(&request, reservation)?;
            encode(store.inspect_template(record.id)?)
        }
        Action::Templates => {
            let mut values = Vec::new();
            for record in store.list_templates()? {
                if record.state != State::Deleted {
                    values.push(store.inspect_template(record.id)?);
                }
            }
            encode(values)
        }
        Action::Template(target) => encode(store.inspect_template(&target)?),
        Action::TemplateRemove(target, request) => {
            let record = store.remove_template(&target, request.request_id)?;
            encode(store.inspect_template(record.id)?)
        }
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
