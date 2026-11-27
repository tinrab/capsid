use std::num::NonZeroU16;

use cell_model::{AttemptId, InstanceId, NodeId, RequestId, WorkspaceAttachmentId, WorkspaceGrantId};
use serde::{Deserialize, Serialize};

use crate::{logs::LogStream, node::Capability};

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
    pub(crate) fn capability(&self) -> Option<Capability> {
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
