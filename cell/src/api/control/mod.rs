pub(crate) mod checkpoints;
pub(crate) mod egress;
pub(crate) mod groups;
pub(crate) mod images;
pub(crate) mod instances;
pub(crate) mod ledgers;
pub(crate) mod networks;
pub(crate) mod nodes;
pub(crate) mod pools;
pub(crate) mod registry_logins;
pub(crate) mod secrets;
pub(crate) mod templates;
pub(crate) mod volumes;
pub(crate) mod workloads;
pub(crate) mod workspaces;

use std::path::Path;

use cell_model::{Instance, PublishedPort, RequestId};
use cell_protocol::ErrorReport;
use tokio::sync::oneshot;

use super::pools::Pending;
use crate::{
    diagnostic,
    error::{Error, Result},
    host, management,
    preparation::Images,
    pruning, pull,
    secrets::HostKey,
    store::{ControllerStore, PoolAccess},
    template::files,
    volume,
    worker::{Worker, admission::Reservations},
};

pub(crate) type Reply<T> = oneshot::Sender<Result<T>>;

pub(crate) type Job = Box<dyn for<'a> FnOnce(Owners<'a>) + Send>;

// The instance a request reaches: lifecycle access mutates it, a lease only uses it.
pub(crate) enum InstanceUse<'a> {
    Lifecycle(&'a str),

    Lease(&'a str),
}

pub(crate) trait Request: Send + Sized + 'static {
    type Reply: Send + 'static;

    const ADMITS_RESOURCES: bool = false;

    fn run(self, owners: Owners<'_>) -> Result<Self::Reply>;

    fn request_id(&self) -> Option<RequestId> {
        None
    }

    fn instance(&self) -> Option<InstanceUse<'_>> {
        None
    }

    fn respond(self, owners: Owners<'_>, reply: Reply<Self::Reply>) {
        let _ = reply.send(self.run(owners));
    }
}

pub(crate) fn job<R: Request>(request: R, reply: Reply<R::Reply>) -> Job {
    Box::new(
        move |mut owners: Owners<'_>| match admit(&request, &mut owners) {
            Ok(()) => request.respond(owners, reply),
            Err(error) => {
                let _ = reply.send(Err(error));
            }
        },
    )
}

#[cfg(test)]
pub(crate) fn execute<R: Request>(request: R, mut owners: Owners<'_>) -> Result<R::Reply> {
    admit(&request, &mut owners)?;
    request.run(owners)
}

fn remote_attachment_guard(instance: &Instance) -> Result<()> {
    if instance.worker.is_some() {
        return Err(Error::unsupported(
            "remote attachment routing is not available yet",
        ));
    }
    Ok(())
}

fn require_unpublished(published_ports: &[PublishedPort]) -> Result<()> {
    if !published_ports.is_empty() {
        return Err(Error::unsupported(
            "remote runs require no publications; use a cluster service declaration to publish ports",
        ));
    }
    Ok(())
}

pub(crate) struct Owners<'a> {
    pub(crate) root: &'a Path,
    pub(crate) worker: &'a mut Worker,
    pub(crate) store: &'a mut ControllerStore,
    pub(crate) images: &'a mut Images,
    pub(crate) pruner: &'a mut pruning::Controller,
    pub(crate) pulls: &'a mut pull::Controller,
    pub(crate) management: &'a mut management::Controller,
    pub(crate) pool_claims: &'a mut Pending,
    pub(crate) secret_key: Option<&'a HostKey>,
}

pub(crate) fn refresh_admission(
    root: &Path,
    worker: &mut Worker,
    store: &ControllerStore,
    images: &Images,
    management: &management::Controller,
) -> Result<Reservations> {
    // An unreadable owner must never leave a previously smaller budget usable.
    worker.reserve_auxiliary(None);
    let helpers = management.reservations()?
        + volume::controller::reservations(root, store)?
        + files::reservations(root, store)?;
    let resources = images.reservations()? + helpers;
    worker.reserve_publications(store.publication_memory_mib()?);
    worker.reserve_auxiliary(Some(resources));
    Ok(helpers)
}

fn admit<R: Request>(request: &R, owners: &mut Owners<'_>) -> Result<()> {
    owners
        .worker
        .reserve_acquisitions(owners.pulls.reservations());
    if request.request_id().is_some_and(RequestId::is_internal) {
        return Err(Error::conflict(
            "request ID belongs to an automatic restart operation",
        ));
    }

    if let Some(instance) = request.instance() {
        check_instance_access(owners.store, instance)?;
    }

    if R::ADMITS_RESOURCES
        && let Err(error) = refresh_admission(
            owners.root,
            owners.worker,
            owners.store,
            owners.images,
            owners.management,
        )
    {
        // Existing receipts remain replayable. New admission fails closed
        // through the unavailable worker budget, while stop remains usable.
        diagnostic::error!("shared resource reservations: {}", error.report());
    }
    Ok(())
}

fn check_instance_access(store: &mut ControllerStore, target: InstanceUse<'_>) -> Result<()> {
    let now = host::boot_time()?;
    let (target, access) = match target {
        InstanceUse::Lifecycle(target) => (target, PoolAccess::Lifecycle),
        InstanceUse::Lease(target) => (target, PoolAccess::Lease(&now)),
    };
    let instance = store.find_instance(target)?;
    store.pool_access(instance.id, access)?;
    if store.checkpoint_busy(instance.id)? || store.template_busy(instance.id)? {
        return Err(Error::conflict(
            "instance is owned by an active checkpoint or template capture",
        ));
    }
    Ok(())
}
