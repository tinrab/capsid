use capsid_model::{
    DesiredState, IdempotentRequest, ObservedState, RequestId,
    template::{self, Inspection, State},
};
use capsid_store::PoolAccess;

use capsid_controller::{Context, Request};
use capsid_worker::IntentStore;
use capsid_template::files;
use capsid_artifact::ArtifactCache;
use capsid_error::{Error, Result};

pub(crate) struct Create {
    pub(crate) request: template::CreateRequest,
}

impl Request for Create {
    type Reply = Inspection;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let Context {
            root,
            worker,
            store,
            management,
            ..
        } = context;
        let request = self.request;
        if let Some(record) = store.replay_create_template(&request)? {
            return Ok(store.inspect_template(record.id)?);
        }

        let instance = store.find_instance(&request.instance)?;
        store.pool_access(instance.id, PoolAccess::Lifecycle)?;
        if instance.desired != DesiredState::Stopped
            || !matches!(instance.observed, ObservedState::Stopped { .. })
        {
            return Err(Error::conflict(
                "template capture requires an explicitly stopped standalone source",
            ));
        }

        if management.busy(instance.id) || store.management_busy(instance.id)? {
            return Err(Error::busy(
                "template source still has a file-management owner; wait for its operation to finish",
            ));
        }

        // A worker captures the source it ran and keeps no reservation here
        // beyond the copy the controllers receive.
        if instance.worker.is_some() {
            if !store.remote_restart_ready(&instance)? {
                return Err(Error::busy(
                    "template source application termination is not confirmed; stop it and wait for cleanup",
                ));
            }

            let reservation = 2 * u64::from(instance.spec.resources.writable_mib) * 1024 * 1024;
            files::headroom(root, reservation)?;
            let record = store.create_template(&request, reservation)?;
            return Ok(store.inspect_template(record.id)?);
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
        Ok(store.inspect_template(record.id)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Inspection>;

    fn run(self, Context { store, .. }: Context<'_>) -> Result<Vec<Inspection>> {
        let mut inspections = Vec::new();
        for record in store.list_templates()? {
            if record.state != State::Deleted {
                inspections.push(store.inspect_template(record.id)?);
            }
        }
        Ok(inspections)
    }
}

pub(crate) struct Get {
    pub(crate) target: String,
}

impl Request for Get {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        Ok(context.store.inspect_template(&self.target)?)
    }
}

pub(crate) struct Share {
    pub(crate) target: String,

    pub(crate) shared: bool,
}

impl Request for Share {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let record = context.store.share_template(&self.target, self.shared)?;
        Ok(context.store.inspect_template(record.id)?)
    }
}

pub(crate) struct Remove {
    pub(crate) target: String,

    pub(crate) request: IdempotentRequest,
}

impl Request for Remove {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, Context { store, .. }: Context<'_>) -> Result<Inspection> {
        let record = store.remove_template(&self.target, self.request.request_id)?;
        Ok(store.inspect_template(record.id)?)
    }
}
