pub mod direct;
#[cfg(test)]
mod testing;

mod broker;
mod channel;
pub mod selection;
pub mod workspace;

use std::{num::NonZeroU16, time::Duration};

pub use broker::{Broker, Claimed};
pub(crate) use broker::{ClaimState, Delegated, Entry, at_capacity};
use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, DesiredState, InstanceId, NodeId, ObservedState, RequestId, WorkspaceAttachmentId,
    WorkspaceGrantId, cluster::WorkerSession, logs::LogStream, management::Desired,
    time::UnixMillis,
};
use capsid_placement::node::Capability;
use capsid_store::ControllerStore;
pub use channel::{Channel, Registration, read, result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const MAX_STREAMS: usize = 32;

pub const MAX_STREAMS_PER_NODE: usize = 8;

// Workspace data streams have their own limits so bulk transfers cannot starve
// control attachments.
pub const MAX_DATA_STREAMS: usize = 128;

pub const MAX_DATA_STREAMS_PER_NODE: usize = 64;

// Draining tickets hold no capacity, so this bounds how many can wait for
// their TLS tail at once.
const MAX_ENTRIES: usize = 512;

const PENDING_TTL: Duration = Duration::from_secs(4);

pub const PREPARE_TTL: Duration = Duration::from_secs(30);

// Tickets travel in worker poll replies, which share the cluster request limit.
pub const MAX_TICKET_BYTES: usize = 32 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ticket {
    pub id: Uuid,
    pub target: Target,
    pub operation: Operation,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Target {
    pub node: NodeId,
    pub instance: InstanceId,
    pub attempt: AttemptId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Operation {
    WorkspaceClient {
        request_id: String,
        action: capsid_protocol::GuestAction,
    },
    WorkspaceStorage {
        request: capsid_protocol::workspace::StorageRequest,
    },
    WorkspaceData {
        attachment: WorkspaceAttachmentId,
        id: WorkspaceGrantId,
        grant: capsid_protocol::workspace::GrantSpec,
    },
    Tcp {
        port: NonZeroU16,
    },
    ManagedCopy {
        request_id: RequestId,
        action: capsid_protocol::copy::Action,
    },
    Copy {
        request_id: RequestId,
        action: capsid_protocol::copy::Action,
    },
    Control {
        request_id: String,
        action: capsid_protocol::GuestAction,
    },
    Logs {
        offset: u64,
        stream: LogStream,
    },
    Result {
        offset: u64,
    },
    Attach {
        exec_id: String,
        offset: u64,
    },
}

impl Operation {
    pub fn capability(&self) -> Option<Capability> {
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

    pub fn is_data(&self) -> bool {
        matches!(self, Self::WorkspaceData { .. })
    }

    pub fn access(&self) -> Access {
        match self {
            Self::WorkspaceData { attachment, id, .. } => Access::WorkspaceData {
                attachment: *attachment,
                grant: *id,
            },
            Self::WorkspaceStorage { .. } => Access::WorkspaceStorage,
            Self::WorkspaceClient { .. } => Access::WorkspaceClient,
            Self::Tcp { port } => Access::Tcp(*port),
            Self::Logs { .. } | Self::Result { .. } => Access::Logs,
            Self::ManagedCopy { .. } => Access::Management,
            _ => Access::Application,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access {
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

pub fn ready(store: &ControllerStore, target: &Target, access: Access) -> Result<bool> {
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
        || UnixMillis::now() >= lease.intent.expires_at
        || lease.state.released()
    {
        return Err(Error::denied(
            "management attachment no longer belongs to an open grant",
        ));
    }
    Ok(())
}

pub fn check(store: &ControllerStore, target: &Target, access: Access) -> Result<()> {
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
        workspace::check_destination(store, target, attachment, grant)?;
    }

    if matches!(
        access,
        Access::WorkspaceStorage | Access::WorkspaceData { .. }
    ) {
        workspace::check_instance(&instance)?;
    }

    if let Access::Tcp(port) = access
        && (!instance
            .spec
            .published_ports
            .iter()
            .any(|declared| declared.guest_port == port)
            || !matches!(instance.observed, ObservedState::Running { application_ready, .. }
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
                || !(matches!(instance.observed, ObservedState::Running { .. })
                    || (access == Access::WorkspaceClient
                        && capsid_model::workspace::client_ready(&instance)))))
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

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttachmentPoll {
    pub session: WorkerSession,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Failure {
    pub busy: bool,
    pub message: String,
}

impl Failure {
    pub fn error(self) -> Error {
        if self.busy {
            Error::conflict(self.message)
        } else {
            Error::internal(self.message)
        }
    }
}

#[cfg(test)]
mod tests;
