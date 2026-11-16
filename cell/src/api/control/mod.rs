mod checkpoints;
mod egress;
mod groups;
mod images;
mod instances;
mod ledgers;
mod networks;
mod nodes;
mod pools;
mod registry_logins;
mod secrets;
mod templates;
mod volumes;
mod workloads;
mod workspaces;

use std::path::Path;

use serde_json::Value;

use super::Action;
use crate::{
    domain::{Instance, PublishedPort, RequestId},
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

struct Owners<'a> {
    root: &'a Path,
    worker: &'a mut Worker,
    store: &'a mut ControllerStore,
    images: &'a mut Images,
    pruner: &'a mut pruning::Controller,
    pulls: &'a mut pull::Controller,
    management: &'a mut management::Controller,
    secret_key: Option<&'a HostKey>,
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

#[expect(
    clippy::too_many_arguments,
    reason = "Keep control-state owners explicit at this single dispatch boundary."
)]
pub(crate) fn dispatch(
    action: Action,
    root: &Path,
    worker: &mut Worker,
    store: &mut ControllerStore,
    images: &mut Images,
    pruner: &mut pruning::Controller,
    pulls: &mut pull::Controller,
    management: &mut management::Controller,
    secret_key: Option<&HostKey>,
) -> Result<Value> {
    worker.reserve_acquisitions(pulls.reservations());
    if action.request_id().is_some_and(RequestId::is_internal) {
        return Err(Error::conflict(
            "request ID belongs to an automatic restart operation",
        ));
    }

    if let Some((target, lifecycle)) = action.instance_access() {
        check_instance_access(store, target, lifecycle)?;
    }

    if action.admits_resources()
        && let Err(error) = refresh_admission(root, worker, store, images, management)
    {
        // Existing receipts remain replayable. New admission fails closed
        // through the unavailable worker budget, while stop remains usable.
        eprintln!("shared resource reservations: {error}");
    }

    let owners = Owners {
        root,
        worker,
        store,
        images,
        pruner,
        pulls,
        management,
        secret_key,
    };
    match action {
        Action::Pool(action) => pools::dispatch(action, owners),
        Action::Template(action) => templates::dispatch(action, owners),
        Action::Checkpoint(action) => checkpoints::dispatch(action, owners),
        Action::Workspace(action) => workspaces::dispatch(action, owners),
        Action::Group(action) => groups::dispatch(action, owners),
        Action::Network(action) => networks::dispatch(action, owners),
        Action::Ledger(action) => ledgers::dispatch(action, owners),
        Action::Node(action) => nodes::dispatch(action, owners),
        Action::Secret(action) => secrets::dispatch(action, owners),
        Action::RegistryLogin(action) => registry_logins::dispatch(action, owners),
        Action::Egress(action) => egress::dispatch(action, owners),
        Action::Instance(action) => instances::dispatch(action, owners),
        Action::Workload(action) => workloads::dispatch(action, owners),
        Action::Volume(action) => volumes::dispatch(action, owners),
        Action::Image(action) => images::dispatch(action, owners),
    }
}

// Lifecycle access mutates the instance; other access only leases it.
fn check_instance_access(store: &mut ControllerStore, target: &str, lifecycle: bool) -> Result<()> {
    let instance = store.find_instance(target)?;
    let now = host::boot_time()?;
    let access = if lifecycle {
        PoolAccess::Lifecycle
    } else {
        PoolAccess::Lease(&now)
    };
    store.pool_access(instance.id, access)?;
    if store.checkpoint_busy(instance.id)? || store.template_busy(instance.id)? {
        return Err(Error::conflict(
            "instance is owned by an active checkpoint or template capture",
        ));
    }
    Ok(())
}
