use std::{num::NonZeroU16, time::Duration};

use capsid_cluster_protocol::{Call, Route};
use capsid_core::Category;
use capsid_error::Error;
use capsid_model::{
    AttemptId, CallId, Instance, InstanceId, NodeId, ProjectId, RequestId, TicketId,
    WorkspaceAttachmentId, WorkspaceGrantId, cluster::WorkerSession, logs::LogStream,
};
use capsid_placement::node::Capability;
use capsid_protocol::{
    GuestAction, copy,
    workspace::{GrantSpec, StorageRequest},
};
use serde::{Deserialize, Serialize};

// How long a worker waits for more output, which is less than its reply may take.
pub const MAX_LOG_WAIT: Duration = Duration::from_secs(2);

pub const MAX_TICKET_BYTES: usize = 32 * 1024;

// Tickets that travel in one answer to a worker.
pub(crate) const MAX_OFFER_BYTES: usize = 1024 * 1024;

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
    pub project: ProjectId,
    pub node: NodeId,
    pub instance: InstanceId,
    pub attempt: AttemptId,
}

impl Target {
    // The instance's current attempt.
    pub fn of(instance: &Instance) -> Self {
        Self {
            project: instance.project,
            node: instance.worker,
            instance: instance.id,
            attempt: instance.attempt,
        }
    }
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
        // How long the worker waits for output past `offset`, up to
        // `MAX_LOG_WAIT`, while the attempt runs.
        wait_ms: u64,
    },
    Result {
        offset: u64,
    },
    // What a call has yielded past `offset`, after at most `wait_ms`.
    Stream {
        call: CallId,
        offset: u64,
        wait_ms: u64,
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
            Self::Logs { .. } | Self::Result { .. } | Self::Stream { .. } => Access::Logs,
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

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttachmentPoll {
    pub session: WorkerSession,
}

impl Call for AttachmentPoll {
    type Reply = Vec<Ticket>;

    fn route(&self) -> Route {
        Route::Attachments
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Failure {
    pub category: Category,
    pub message: String,
}

impl Failure {
    pub fn error(self) -> Error {
        Error::failure(self.category, self.message)
    }
}
