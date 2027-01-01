use std::{fmt, num::NonZeroU16, time::Duration};

use capsid_cluster_protocol::{Call, Route};
use capsid_core::{
    Category,
    units::{KIB, MIB},
};
use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, CallId, Instance, InstanceId, NodeId, ProjectId, RequestId, ShardId, TicketId,
    WorkspaceAttachmentId, WorkspaceGrantId, cluster::WorkerSession, logs::LogStream,
};
use capsid_placement::node::Capability;
use capsid_protocol::{
    GuestAction, copy, reason,
    workspace::{GrantSpec, StorageRequest},
};
use serde::{Deserialize, Serialize};

// How long a worker waits for more output, which is less than its reply may take.
pub const LOG_WAIT_TIMEOUT: Duration = Duration::from_secs(2);

pub const MAX_TICKET_BYTES: u64 = 32 * KIB;

// Tickets that travel in one answer to a worker.
pub(crate) const MAX_OFFER_BYTES: u64 = MIB;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ticket {
    pub id: TicketId,

    pub target: Destination,

    pub operation: Operation,
}

// Where a ticket leads: an attempt on a worker, or the worker itself, for
// what a worker serves on its own, such as a ledger's shard it sequences.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Destination {
    Attempt(Target),

    Worker { project: ProjectId, node: NodeId },
}

impl Destination {
    pub fn node(&self) -> NodeId {
        match self {
            Self::Attempt(target) => target.node,
            Self::Worker { node, .. } => *node,
        }
    }

    pub fn project(&self) -> ProjectId {
        match self {
            Self::Attempt(target) => target.project,
            Self::Worker { project, .. } => *project,
        }
    }

    // The attempt a ticket leads to; a worker's own operations name none.
    pub fn attempt(&self) -> Result<&Target> {
        match self {
            Self::Attempt(target) => Ok(target),
            Self::Worker { .. } => Err(Error::denied("the attachment names no attempt")),
        }
    }
}

impl fmt::Display for Destination {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Attempt(target) => write!(formatter, "{} {}", target.node, target.attempt),
            Self::Worker { node, .. } => write!(formatter, "{node}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
        // `LOG_WAIT_TIMEOUT`, while the attempt runs.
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
    // One call to a ledger's shard that the worker sequences, as the operator
    // makes it.
    Ledger {
        shard: ShardId,
    },
    // What the leader has a worker send to the bucket of the cluster's backups,
    // or fetch from it.
    Offsite,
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
            Self::Tcp { .. } => Access::Tcp,
            Self::Logs { .. } | Self::Result { .. } | Self::Stream { .. } => Access::Logs,
            Self::ManagedCopy { .. } => Access::Management,
            Self::Ledger { shard } => Access::Ledger(*shard),
            Self::Offsite => Access::Offsite,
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
    Tcp,
    Application,
    Logs,
    Management,
    Ledger(ShardId),
    Offsite,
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
    pub fn of(error: &Error) -> Self {
        Self {
            category: error.category(),
            message: reason::of(error),
        }
    }

    pub fn error(self) -> Error {
        Error::failure(self.category, self.message)
    }
}
