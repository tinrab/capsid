//! Dispatch accepted API requests on the single control-state owner.

use crate::{
    admission::Reservations, domain::Instance, management::Jobs, secrets::HostKey, template::files,
    volume_jobs,
};
use std::path::Path;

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
use super::Action;
use super::ApiError;
use crate::domain::InstanceSpec;
use crate::domain::RequestId;
use crate::domain::RunSpec;
use crate::preparation::ImageJobs;
use crate::pruning::Pruner;
use crate::pull::PullJobs;
use crate::store::ControllerStore;
use crate::worker::Worker;
use axum::http::StatusCode;
use serde_json::Value;
use std::io;

fn remote_attachment_guard(instance: &Instance) -> io::Result<()> {
    if instance.worker.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "remote attachment routing is not available yet",
        ));
    }
    Ok(())
}
fn remote_spec_options(spec: &InstanceSpec) -> io::Result<()> {
    if !spec.published_ports.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "remote runs require no publications; use a cluster service declaration to publish ports",
        ));
    }
    Ok(())
}
fn remote_run_options(run: &RunSpec) -> io::Result<()> {
    if !run.published_ports.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "remote runs require no publications; use a cluster service declaration to publish ports",
        ));
    }
    Ok(())
}

/// Control-state owners lent to one action handler.
struct Owners<'a> {
    root: &'a Path,
    worker: &'a mut Worker,
    store: &'a mut ControllerStore,
    images: &'a mut ImageJobs,
    pruner: &'a mut Pruner,
    pulls: &'a mut PullJobs,
    management: &'a mut Jobs,
    secret_key: Option<&'a HostKey>,
}

pub(super) fn refresh_admission(
    root: &Path,
    worker: &mut Worker,
    store: &ControllerStore,
    images: &ImageJobs,
    management: &Jobs,
) -> io::Result<Reservations> {
    // An unreadable owner must never leave a previously smaller budget usable.
    worker.reserve_auxiliary(None);
    let helpers = management.reservations()?
        + volume_jobs::reservations(root, store)?
        + files::reservations(root, store)?;
    let resources = images.reservations()? + helpers;
    worker.reserve_publications(store.publication_memory_mib().map_err(io::Error::other)?);
    worker.reserve_auxiliary(Some(resources));
    Ok(helpers)
}

#[expect(
    clippy::too_many_arguments,
    reason = "Keep control-state owners explicit at this single dispatch boundary."
)]
pub(super) fn dispatch(
    action: Action,
    root: &Path,
    worker: &mut Worker,
    store: &mut ControllerStore,
    images: &mut ImageJobs,
    pruner: &mut Pruner,
    pulls: &mut PullJobs,
    management: &mut Jobs,
    secret_key: Option<&HostKey>,
) -> Result<Value, ApiError> {
    worker.reserve_acquisitions(pulls.reservations());
    let request = match &action {
        Action::PoolCreate(value) => Some(value.request_id),
        Action::PoolMutate(_, value) => Some(value.request_id),
        Action::PoolClaim(_, value) => Some(value.request_id),
        Action::TemplateCreate(value) => Some(value.request_id),
        Action::TemplateRemove(_, value) => Some(value.request_id),
        Action::CheckpointCreate(value) => Some(value.request_id),
        Action::CheckpointRestore(_, value) | Action::CheckpointRemove(_, value) => {
            Some(value.request_id)
        }
        Action::WorkspaceCreate(value) => Some(value.request_id),
        Action::WorkspaceAttach(_, value) => Some(value.request_id),
        Action::WorkspaceDetach(_, value) => Some(value.request_id),
        Action::WorkspaceRemove(_, value) => Some(*value),
        Action::GroupCreate(value) => Some(value.request_id),
        Action::GroupSubmit(_, value) => Some(value.request_id),
        Action::GroupCancel(_, value) | Action::GroupRemove(_, value) => Some(value.request_id),
        Action::NetworkCreate(value) => Some(value.request_id),
        Action::NetworkRemove(_, value) => Some(*value),
        Action::LedgerCreate(value) => Some(value.request_id),
        Action::LedgerRemove(_, value) => Some(*value),
        Action::LedgerAppend(_, value) => Some(value.request_id),
        Action::LedgerSnapshot(_, value) => Some(value.request_id),
        Action::SecretPut(value) => Some(value.request_id),
        Action::EgressPut(value) => Some(value.request_id),
        Action::EgressRemove(value) => Some(value.request_id),
        Action::EgressRevoke(_, value) => Some(value.request_id),
        Action::Deploy(value) => Some(value.request_id),
        Action::WorkloadRemove(_, value) => Some(value.request_id),
        Action::WorkloadRollback(_, value) => Some(value.request_id),
        Action::WorkloadScale(_, value) => Some(value.request_id),
        Action::Autoscale(_, value) => Some(value.request_id),
        Action::AutoscaleQueueMutation(_, value) => Some(value.request_id),
        Action::JobRetry(_, value) => Some(value.request_id),
        Action::VolumeCreate(value) => Some(value.request_id),
        Action::VolumeRemove(_, value) | Action::CancelRun(value) => Some(*value),
        Action::Pull(value) => Some(value.request_id),
        Action::Run(value) => Some(value.request_id),
        Action::Prune(value) => Some(value.request_id),
        Action::ImportImage(value, _) => Some(value.request_id),
        Action::Create(value, _) => Some(value.request_id),
        Action::Start(_, value) | Action::Mutation(_, value, _) => Some(value.request_id),
        Action::CopyEndpoint(_, value) => Some(value.request_id),
        _ => None,
    };
    if request.is_some_and(RequestId::is_internal) {
        return Err(ApiError(
            StatusCode::CONFLICT,
            "request ID belongs to an automatic restart operation".into(),
        ));
    }
    let checkpoint_target = match &action {
        Action::Start(target, _)
        | Action::Mutation(target, _, _)
        | Action::CopyEndpoint(target, _)
        | Action::TcpAttach(target, _) => Some(target.as_str()),
        Action::WorkspaceAttach(_, request) => Some(request.instance.as_str()),
        _ => None,
    };
    if let Some(target) = checkpoint_target {
        let instance = store.get(target)?;
        let lifecycle = matches!(
            action,
            Action::Start(..) | Action::Mutation(..) | Action::WorkspaceAttach(..)
        );
        store.pool_access(instance.id, lifecycle)?;
        if store.checkpoint_busy(instance.id)? || store.template_busy(instance.id)? {
            return Err(ApiError(
                StatusCode::CONFLICT,
                "instance is owned by an active checkpoint or template capture".into(),
            ));
        }
    }
    if matches!(
        &action,
        Action::ReserveUpload(_, _)
            | Action::TemplateCreate(_)
            | Action::GroupSubmit(_, _)
            | Action::Deploy(_)
            | Action::WorkloadRollback(_, _)
            | Action::WorkloadScale(_, _)
            | Action::VolumeCreate(_)
            | Action::Run(_)
            | Action::Create(_, _)
            | Action::Start(_, _)
            | Action::CheckpointRestore(_, _)
            | Action::CopyEndpoint(_, _)
    ) && let Err(error) = refresh_admission(root, worker, store, images, management)
    {
        // Existing receipts remain replayable. New admission fails closed
        // through the unavailable worker budget, while stop remains usable.
        eprintln!("shared resource reservations: {error}");
    }
    match action {
        Action::PoolCreate(..)
        | Action::Pools
        | Action::Pool(..)
        | Action::PoolMutate(..)
        | Action::PoolClaim(..)
        | Action::PoolClaimLookup(..)
        | Action::PoolClaimCancel(..)
        | Action::PoolRelease(..) => pools::dispatch(
            action,
            Owners {
                root,
                worker,
                store,
                images,
                pruner,
                pulls,
                management,
                secret_key,
            },
        ),
        Action::WorkspaceCreate(..)
        | Action::WorkspaceData(..)
        | Action::WorkspaceDataCheck(..)
        | Action::Workspaces
        | Action::Workspace(..)
        | Action::WorkspaceAttach(..)
        | Action::WorkspaceAttachment(..)
        | Action::WorkspaceDetach(..)
        | Action::WorkspaceRemove(..) => workspaces::dispatch(
            action,
            Owners {
                root,
                worker,
                store,
                images,
                pruner,
                pulls,
                management,
                secret_key,
            },
        ),
        Action::GroupCreate(..)
        | Action::Groups
        | Action::Group(..)
        | Action::GroupSubmit(..)
        | Action::GroupCancel(..)
        | Action::GroupRemove(..) => groups::dispatch(
            action,
            Owners {
                root,
                worker,
                store,
                images,
                pruner,
                pulls,
                management,
                secret_key,
            },
        ),
        Action::PrivateConnect(..)
        | Action::NetworkCreate(..)
        | Action::Networks
        | Action::Network(..)
        | Action::NetworkStatus(..)
        | Action::NetworkRemove(..) => networks::dispatch(
            action,
            Owners {
                root,
                worker,
                store,
                images,
                pruner,
                pulls,
                management,
                secret_key,
            },
        ),
        Action::LedgerCreate(..)
        | Action::Ledgers
        | Action::Ledger(..)
        | Action::LedgerRemove(..)
        | Action::LedgerAppend(..)
        | Action::LedgerRead(..)
        | Action::Guest(..)
        | Action::LedgerSnapshot(..) => ledgers::dispatch(
            action,
            Owners {
                root,
                worker,
                store,
                images,
                pruner,
                pulls,
                management,
                secret_key,
            },
        ),
        Action::SecretPut(..) | Action::Secrets | Action::Secret(..) => secrets::dispatch(
            action,
            Owners {
                root,
                worker,
                store,
                images,
                pruner,
                pulls,
                management,
                secret_key,
            },
        ),
        Action::RegistryLoginPut(..) | Action::RegistryLogins | Action::RegistryLoginRemove(..) => {
            registry_logins::dispatch(
                action,
                Owners {
                    root,
                    worker,
                    store,
                    images,
                    pruner,
                    pulls,
                    management,
                    secret_key,
                },
            )
        }
        Action::EgressPut(..)
        | Action::EgressRemove(..)
        | Action::EgressList(..)
        | Action::EgressNamed(..)
        | Action::EgressRevision(..)
        | Action::EgressGrant(..)
        | Action::EgressInspection(..)
        | Action::EgressStatus(..)
        | Action::EgressOperations(..)
        | Action::EgressLocal(..)
        | Action::EgressRevoke(..) => egress::dispatch(
            action,
            Owners {
                root,
                worker,
                store,
                images,
                pruner,
                pulls,
                management,
                secret_key,
            },
        ),
        Action::Node
        | Action::Controllers
        | Action::ControllerRemove(..)
        | Action::NodePolicies
        | Action::NodeLosses
        | Action::NodeDrain(..)
        | Action::NodeResume(..) => nodes::dispatch(
            action,
            Owners {
                root,
                worker,
                store,
                images,
                pruner,
                pulls,
                management,
                secret_key,
            },
        ),
        Action::ReserveUpload(..)
        | Action::TcpAttach(..)
        | Action::Run(..)
        | Action::RunStatus(..)
        | Action::CancelRun(..)
        | Action::Create(..)
        | Action::List
        | Action::Get(..)
        | Action::Operation(..)
        | Action::Attempts(..)
        | Action::Start(..)
        | Action::Mutation(..)
        | Action::CopyEndpoint(..)
        | Action::RemoteManagementAccepted(..)
        | Action::RemoteManagementClose(..) => instances::dispatch(
            action,
            Owners {
                root,
                worker,
                store,
                images,
                pruner,
                pulls,
                management,
                secret_key,
            },
        ),
        Action::Deploy(..)
        | Action::JobRuns(..)
        | Action::JobRun(..)
        | Action::JobRetry(..)
        | Action::WorkloadRevisions(..)
        | Action::WorkloadRollback(..)
        | Action::WorkloadScale(..)
        | Action::Autoscale(..)
        | Action::AutoscaleQueue(..)
        | Action::AutoscaleQueueMutation(..)
        | Action::AutoscaleQueueReport(..)
        | Action::Workloads
        | Action::Workload(..)
        | Action::WorkloadRemove(..) => workloads::dispatch(
            action,
            Owners {
                root,
                worker,
                store,
                images,
                pruner,
                pulls,
                management,
                secret_key,
            },
        ),
        Action::VolumeCreate(..)
        | Action::Volumes
        | Action::Volume(..)
        | Action::VolumeRemove(..) => volumes::dispatch(
            action,
            Owners {
                root,
                worker,
                store,
                images,
                pruner,
                pulls,
                management,
                secret_key,
            },
        ),
        Action::Pull(..)
        | Action::PullStatus(..)
        | Action::Prune(..)
        | Action::PruneStatus(..)
        | Action::ImportImage(..)
        | Action::Images
        | Action::Image(..)
        | Action::Preparation(..) => images::dispatch(
            action,
            Owners {
                root,
                worker,
                store,
                images,
                pruner,
                pulls,
                management,
                secret_key,
            },
        ),
        Action::TemplateCreate(..)
        | Action::Templates
        | Action::Template(..)
        | Action::TemplateRemove(..) => templates::dispatch(
            action,
            Owners {
                root,
                worker,
                store,
                images,
                pruner,
                pulls,
                management,
                secret_key,
            },
        ),
        Action::CheckpointCreate(..)
        | Action::Checkpoints
        | Action::Checkpoint(..)
        | Action::CheckpointRestore(..)
        | Action::CheckpointRemove(..) => checkpoints::dispatch(
            action,
            Owners {
                root,
                worker,
                store,
                images,
                pruner,
                pulls,
                management,
                secret_key,
            },
        ),
    }
}
