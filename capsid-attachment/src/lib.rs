pub mod direct;
#[cfg(test)]
mod testing;

mod broker;
mod channel;
pub mod selection;
pub mod workspace;

use std::{num::NonZeroU16, time::Duration};

use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, Category, DesiredState, Instance, InstanceId, NodeId, ObservedState, RequestId,
    TicketId, WorkspaceAttachmentId, WorkspaceGrantId, cluster::WorkerSession, logs::LogStream,
    management::Desired, time::UnixMillis, workspace::client_ready,
};
use capsid_placement::node::Capability;
use capsid_protocol::{
    GuestAction, GuestResult, copy,
    workspace::{GrantSpec, StorageRequest},
};
use capsid_runtime::Channel as RuntimeChannel;
use capsid_store::ControllerStore;
use serde::{Deserialize, Serialize};
use tokio::task;

pub use crate::{
    broker::{Broker, Claimed},
    channel::Channel,
};
pub(crate) use crate::{
    broker::{ClaimState, Delegated, Entry, at_capacity},
    channel::Registration,
};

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
    pub id: TicketId,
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
        action: GuestAction,
    },
    WorkspaceStorage {
        request: StorageRequest,
    },
    WorkspaceData {
        attachment: WorkspaceAttachmentId,
        id: WorkspaceGrantId,
        grant: GrantSpec,
    },
    Tcp {
        port: NonZeroU16,
    },
    ManagedCopy {
        request_id: RequestId,
        action: copy::Action,
    },
    Copy {
        request_id: RequestId,
        action: copy::Action,
    },
    Control {
        request_id: String,
        action: GuestAction,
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

pub fn ready(
    store: &ControllerStore,
    target: &Target,
    access: Access,
    now: UnixMillis,
) -> Result<bool> {
    if access == Access::Management {
        check_management_open(store, target, now)?;
        return Ok(store.management_accepted(target.attempt)?);
    }

    check_execution(store, target, access)?;
    Ok(true)
}

pub fn check(
    store: &ControllerStore,
    target: &Target,
    access: Access,
    now: UnixMillis,
) -> Result<()> {
    // Only a management attachment can be open but not yet accepted.
    if !ready(store, target, access, now)? {
        return Err(Error::denied(
            "management attachment no longer belongs to an accepted grant",
        ));
    }
    Ok(())
}

fn check_management_open(store: &ControllerStore, target: &Target, now: UnixMillis) -> Result<()> {
    let lease = store.find_management_lease(target.attempt)?;
    if lease.node != target.node
        || lease.intent.instance != target.instance
        || lease.intent.desired != Desired::Open
        || now >= lease.intent.expires_at
        || lease.state.released()
    {
        return Err(Error::denied(
            "management attachment no longer belongs to an open grant",
        ));
    }
    Ok(())
}

pub(crate) fn check_execution(
    store: &ControllerStore,
    target: &Target,
    access: Access,
) -> Result<()> {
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
        && (!declares_port(&instance, port) || !instance.observed_ready())
    {
        return Err(Error::denied(
            "TCP attachment requires a declared port and ready application",
        ));
    }

    // Logs stay readable after the attempt stops or is replaced.
    if instance.worker != Some(target.node)
        || (access != Access::Logs && !runs_attempt(&instance, target.attempt, access))
        || !ran_attempt(store, instance.id, target.attempt)?
    {
        return Err(Error::denied(
            "attachment no longer belongs to the authorized instance and attempt",
        ));
    }
    Ok(())
}

fn declares_port(instance: &Instance, port: NonZeroU16) -> bool {
    instance
        .spec
        .published_ports
        .iter()
        .any(|declared| declared.guest_port == port)
}

// Whether the instance should be running this attempt now; a workspace client
// may attach while its guest still mounts workspaces.
fn runs_attempt(instance: &Instance, attempt: AttemptId, access: Access) -> bool {
    instance.attempt == attempt
        && instance.desired == DesiredState::Running
        && (matches!(instance.observed, ObservedState::Running { .. })
            || (access == Access::WorkspaceClient && client_ready(instance)))
}

fn ran_attempt(store: &ControllerStore, instance: InstanceId, attempt: AttemptId) -> Result<bool> {
    Ok(store
        .list_execution_attempts(instance)?
        .iter()
        .any(|ran| ran.id == attempt))
}

// Runs a guest request against a VM on this host, off the async runtime.
pub async fn request_local(
    channel: RuntimeChannel,
    attempt: AttemptId,
    request_id: String,
    action: GuestAction,
) -> Result<GuestResult> {
    Ok(task::spawn_blocking(move || channel.request(attempt, &request_id, action)).await??)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttachmentPoll {
    pub session: WorkerSession,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Failure {
    pub category: Category,
    pub message: String,
}

impl Failure {
    pub fn error(self) -> Error {
        Error::new(self.category, self.message)
    }
}

#[cfg(test)]
mod tests;
