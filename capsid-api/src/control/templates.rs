use capsid_artifact::ArtifactCache;
use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    DesiredState, IdempotentRequest, ObservedState, RequestId,
    access::{Action, Object, ObjectKind, Verb},
    mib, project,
    template::{self, Inspection, State},
};
use capsid_store::PoolAccess;
use capsid_template::files;
use capsid_worker::IntentStore;

use crate::tokens::Caller;

pub(crate) struct Create {
    pub request: template::CreateRequest,
}

impl Request for Create {
    type Reply = Inspection;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let request = self.request;
        if let Some(record) = context.store.replay_create_template(&request)? {
            return Ok(context.store.inspect_template(record.id)?);
        }

        let instance = context.store.find_instance(&request.instance)?;
        context
            .store
            .pool_access(instance.id, PoolAccess::Lifecycle)?;
        if instance.desired != DesiredState::Stopped
            || !matches!(instance.observed, ObservedState::Stopped { .. })
        {
            return Err(Error::conflict(
                "template capture requires an explicitly stopped standalone source",
            ));
        }

        if context.management.busy(instance.id) || context.store.management_busy(instance.id)? {
            return Err(Error::busy(
                "template source still has a file-management owner; wait for its operation to finish",
            ));
        }

        if !context.restart_ready(&instance)? {
            return Err(Error::busy(
                "template source application termination is not confirmed; stop it and wait for cleanup",
            ));
        }

        // A worker captures the source it ran and keeps no reservation here
        // beyond the copy the controllers receive.
        if instance.worker.is_some() {
            let reservation = 2 * mib(u64::from(instance.spec.resources.writable_mib));
            files::headroom(context.root, reservation)?;
            let record = context.store.create_template(&request, reservation)?;
            return Ok(context.store.inspect_template(record.id)?);
        }

        let _cache = ArtifactCache::open(context.root).try_lock()?;
        let reservation = files::reservation(context.root, &instance.spec)?;
        let reserved = context
            .worker
            .reservations(&context.store.all_instances()?, None)?
            + context.worker.auxiliary().ok_or_else(|| {
                Error::busy("template capture is waiting for shared storage reservations")
            })?;
        files::headroom(
            context.root,
            reservation.saturating_add(reserved.disk_bytes),
        )?;
        let record = context.store.create_template(&request, reservation)?;
        Ok(context.store.inspect_template(record.id)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Inspection>;

    fn run(self, context: Context<'_>) -> Result<Vec<Inspection>> {
        let mut inspections = Vec::new();
        for record in context.store.list_templates()? {
            if record.state != State::Deleted {
                inspections.push(context.store.inspect_template(record.id)?);
            }
        }
        Ok(inspections)
    }
}

pub(crate) struct Get {
    pub target: String,
}

impl Request for Get {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        Ok(context.store.inspect_template(&self.target)?)
    }
}

// Shares a template of the selected project; sharing with every project
// takes `template.write` on the cluster.
pub(crate) struct Share {
    pub caller: Caller,

    pub target: String,

    pub share: project::Share,
}

impl Request for Share {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        if self.share == project::Share::Cluster {
            let write = Action::new(ObjectKind::Template, Verb::Write);
            self.caller
                .require(context.store, write, &Object::cluster(), None, context.wall)?;
        }

        let record = context.store.share_template(&self.target, self.share)?;
        Ok(context.store.inspect_template(record.id)?)
    }
}

pub(crate) struct Remove {
    pub target: String,

    pub request: IdempotentRequest,
}

impl Request for Remove {
    type Reply = Inspection;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let record = context
            .store
            .remove_template(&self.target, self.request.request_id)?;
        Ok(context.store.inspect_template(record.id)?)
    }
}
