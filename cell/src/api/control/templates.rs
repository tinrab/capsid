use serde_json::Value;

use super::Owners;
use crate::{
    api::{TemplateAction, encode},
    domain::{DesiredState, ObservedState},
    error::{Error, Result},
    storage::ArtifactCache,
    store::PoolAccess,
    template::{State, files},
    worker::IntentStore,
};

pub(crate) fn dispatch(action: TemplateAction, owners: Owners<'_>) -> Result<Value, Error> {
    let Owners {
        root,
        worker,
        store,
        management,
        ..
    } = owners;
    match action {
        TemplateAction::Create { request } => {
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
                return Err(Error::busy(
                    "template source still has a file-management owner; wait for its operation to finish",
                ));
            }

            if !worker.restart_ready(&instance)? {
                return Err(Error::busy(
                    "template source application termination is not confirmed; stop it and wait for cleanup",
                ));
            }

            let _cache = ArtifactCache::open(root).try_lock()?;
            let reservation = files::reservation(root, &instance.spec)?;
            let reserved = worker.reservations(&store.list_instances()?, None)?
                + worker.auxiliary().ok_or_else(|| {
                    Error::busy("template capture is waiting for shared storage reservations")
                })?;
            files::headroom(root, reservation.saturating_add(reserved.disk_bytes))?;
            let record = store.create_template(&request, reservation)?;
            encode(store.inspect_template(record.id)?)
        }
        TemplateAction::List => {
            let mut values = Vec::new();
            for record in store.list_templates()? {
                if record.state != State::Deleted {
                    values.push(store.inspect_template(record.id)?);
                }
            }
            encode(values)
        }
        TemplateAction::Get { target } => encode(store.inspect_template(&target)?),
        TemplateAction::Remove { target, request } => {
            let record = store.remove_template(&target, request.request_id)?;
            encode(store.inspect_template(record.id)?)
        }
    }
}
