mod broker;
mod channel;
pub(crate) mod direct;
pub(crate) mod worker;

use std::{num::NonZeroU16, path::Path, time::Duration};

pub use broker::AttachmentUsage;
pub(crate) use broker::{Broker, Claimed};
use broker::{Entry, at_capacity};
use cell_model::{
    AttemptId, DesiredState, InstanceId, NodeId, RequestId, WorkspaceAttachmentId,
    WorkspaceGrantId, time::UnixMillis,
};
use channel::Registration;
pub(crate) use channel::{Channel, read, result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use cell_model::cluster::WorkerSession;

use crate::{
    error::{Error, Result},
    logs::LogStream,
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
pub(crate) struct Target {
    pub node: NodeId,
    pub instance: InstanceId,
    pub attempt: AttemptId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Operation {
    WorkspaceClient {
        request_id: String,
        action: cell_protocol::GuestAction,
    },
    WorkspaceStorage {
        request: cell_protocol::workspace::StorageRequest,
    },
    WorkspaceData {
        attachment: WorkspaceAttachmentId,
        id: WorkspaceGrantId,
        grant: cell_protocol::workspace::GrantSpec,
    },
    Tcp {
        port: NonZeroU16,
    },
    ManagedCopy {
        request_id: RequestId,
        action: cell_protocol::copy::Action,
    },
    Copy {
        request_id: RequestId,
        action: cell_protocol::copy::Action,
    },
    Control {
        request_id: String,
        action: cell_protocol::GuestAction,
    },
    Logs {
        offset: u64,
        stream: LogStream,
    },
    Attach {
        exec_id: String,
        offset: u64,
    },
}

impl Operation {
    fn capability(&self) -> Option<Capability> {
        match self {
            Self::Copy { .. } => Some(Capability::RemoteCopy),
            Self::ManagedCopy { .. } => Some(Capability::Management),
            Self::WorkspaceStorage { .. } => Some(Capability::WorkspaceStorage),
            Self::WorkspaceData { .. } | Self::WorkspaceClient { .. } => {
                Some(Capability::WorkspaceData)
            }
            _ => None,
        }
    }

    pub(crate) fn is_data(&self) -> bool {
        matches!(self, Self::WorkspaceData { .. })
    }

    pub(crate) fn access(&self) -> Access {
        match self {
            Self::WorkspaceData { attachment, id, .. } => Access::WorkspaceData {
                attachment: *attachment,
                grant: *id,
            },
            Self::WorkspaceStorage { .. } => Access::WorkspaceStorage,
            Self::WorkspaceClient { .. } => Access::WorkspaceClient,
            Self::Tcp { port } => Access::Tcp(*port),
            Self::Logs { .. } => Access::Logs,
            Self::ManagedCopy { .. } => Access::Management,
            _ => Access::Application,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Access {
    WorkspaceData {
        attachment: WorkspaceAttachmentId,
        grant: WorkspaceGrantId,
    },
    WorkspaceStorage,
    WorkspaceClient,
    Tcp(NonZeroU16),
    Application,
    Logs,
    Management,
}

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

pub(crate) fn require_capability(root: &Path, node: NodeId) -> Result<()> {
    if super::dispatch::placement_candidates(root, &Default::default())?
        .iter()
        .any(|n| n.node == node && n.report.has(Capability::Attachments))
    {
        return Ok(());
    }
    Err(Error::busy(
        "remote attachment requires an online worker with attachment support",
    ))
}

pub(crate) fn require_copy(root: &Path, node: NodeId) -> Result<()> {
    if super::dispatch::placement_candidates(root, &Default::default())?
        .iter()
        .any(|n| {
            n.node == node
                && n.report.has(Capability::Attachments)
                && n.report.has(Capability::RemoteCopy)
        })
    {
        return Ok(());
    }
    Err(Error::busy(
        "remote copy requires an online worker with copy support",
    ))
}

#[cfg(test)]
mod tests;
