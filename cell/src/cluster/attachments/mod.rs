mod broker;
mod channel;
pub(crate) mod direct;
pub(crate) mod worker;

use std::{path::Path, time::Duration};

pub use broker::AttachmentUsage;
pub(crate) use broker::{Broker, Claimed};
use broker::{Entry, at_capacity};
use cell_model::{DesiredState, NodeId, time::UnixMillis};
use channel::Registration;
pub(crate) use channel::{Channel, read, result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use cell_model::cluster::WorkerSession;

use crate::{
    attachment::{Access, Operation, Target},
    error::{Error, Result},
    management::remote::Desired,
    node::Capability,
    store::ControllerStore,
};

const MAX_STREAMS: usize = 32;
const MAX_STREAMS_PER_NODE: usize = 8;
const PENDING_TTL: Duration = Duration::from_secs(4);

pub(crate) const PREPARE_TTL: Duration = Duration::from_secs(30);

pub(crate) const PROTOCOL: &str = "cell-worker-attachment-v1";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Ticket {
    pub id: Uuid,
    pub target: Target,
    pub operation: Operation,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AttachmentPoll {
    pub session: WorkerSession,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Claim {
    pub session: WorkerSession,
    pub ticket: Uuid,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Failure {
    pub busy: bool,
    pub message: String,
}

impl Failure {
    pub(crate) fn error(self) -> Error {
        if self.busy {
            Error::conflict(self.message)
        } else {
            Error::internal(self.message)
        }
    }
}

pub(crate) fn ready(store: &ControllerStore, target: &Target, access: Access) -> Result<bool> {
    if access == Access::Management {
        check_management_open(store, target)?;
        return store
            .management_accepted(target.attempt)
            .map_err(Error::from);
    }

    check(store, target, access)?;
    Ok(true)
}

fn check_management_open(store: &ControllerStore, target: &Target) -> Result<()> {
    let lease = store.find_management_lease(target.attempt)?;
    if lease.node != target.node
        || lease.intent.instance != target.instance
        || lease.intent.desired != Desired::Open
        || UnixMillis::now().reached(lease.intent.expires_ms)
        || lease.state.released()
    {
        return Err(Error::denied(
            "management attachment no longer belongs to an open grant",
        ));
    }
    Ok(())
}

pub(crate) fn check(store: &ControllerStore, target: &Target, access: Access) -> Result<()> {
    if access == Access::Management {
        check_management_open(store, target)?;
        if !store.management_accepted(target.attempt)? {
            return Err(Error::denied(
                "management attachment no longer belongs to an accepted grant",
            ));
        }
        return Ok(());
    }

    let instance = store.find_instance(target.instance)?;
    if let Access::WorkspaceData { attachment, grant } = access {
        crate::workspace::data::check_destination(store, target, attachment, grant)?;
    }

    if matches!(
        access,
        Access::WorkspaceStorage | Access::WorkspaceData { .. }
    ) {
        crate::workspace::storage::check_instance(&instance)?;
    }

    if let Access::Tcp(port) = access
        && (!instance
            .spec
            .published_ports
            .iter()
            .any(|declared| declared.guest_port == port)
            || !matches!(instance.observed, cell_model::ObservedState::Running { application_ready, .. }
                if application_ready || instance.spec.process.readiness.is_none()))
    {
        return Err(Error::denied(
            "TCP attachment requires a declared port and ready application",
        ));
    }

    if instance.worker != Some(target.node)
        || (access != Access::Logs
            && (instance.attempt != target.attempt
                || instance.desired != DesiredState::Running
                || !(matches!(instance.observed, cell_model::ObservedState::Running { .. })
                    || (access == Access::WorkspaceClient
                        && crate::workspace::client_ready(&instance)))))
        || !store
            .list_execution_attempts(instance.id)?
            .iter()
            .any(|a| a.id == target.attempt)
    {
        return Err(Error::denied(
            "attachment no longer belongs to the authorized instance and attempt",
        ));
    }
    Ok(())
}

pub(crate) fn require_worker(root: &Path, node: NodeId, required: &[Capability]) -> Result<()> {
    if super::dispatch::placement_candidates(root, &Default::default())?
        .iter()
        .any(|candidate| {
            candidate.node == node
                && candidate.report.has(Capability::Attachments)
                && required
                    .iter()
                    .all(|capability| candidate.report.has(*capability))
        })
    {
        return Ok(());
    }
    Err(Error::busy(
        "worker does not advertise the attachment capabilities this operation needs",
    ))
}

#[cfg(test)]
mod tests;
