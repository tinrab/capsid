pub mod boot;
pub mod builder;
pub mod checkpoint;
pub mod console;
pub mod copy;
mod digest;
pub mod encoding;
mod error;
pub mod forwarding;
mod frame;
pub mod guest;
mod ids;
pub mod image;
pub mod network;
pub mod path;
pub mod ports;
mod process;
pub mod readiness;
pub mod reason;
mod report;
pub mod session;
#[cfg(test)]
mod testing;
pub mod volume;
pub mod workspace;

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

pub use digest::{ContentDigest, DigestError, Hasher, HashingReader, HashingWriter};
pub use error::{Error, Result};
pub use frame::{
    FRAME_HEADER_BYTES, FrameDecoder, MAX_FRAME_BYTES, decode_frame, encode_frame, frame_length,
    read_bounded, read_frame, read_frame_body, write_frame,
};
pub use ids::{
    AgentId, AgentTag, AttemptId, BackupId, CheckpointId, ClusterId, DiskStagingId, EgressGrantId,
    InstanceId, JobGroupId, JobRunId, LeaseId, LedgerId, NetworkId, NodeId, OperationId, PoolId,
    PreparationId, ProjectId, ReplicaId, RequestId, RevisionId, ServiceId, TemplateId, TransferId,
    VolumeId, WorkloadId, WorkspaceAttachmentId, WorkspaceGrantId, WorkspaceId,
};
pub use process::{ExecOverrides, ProcessSettings, ReadinessProbe, StopSignal};
pub use report::{ErrorReport, Report, truncate};

pub const VERSION: u32 = 6;

// Every guest request and response of every version starts with its version.
// A peer reads it alone first, so it can name a mismatch instead of failing to
// parse a message whose shape changed.
#[derive(Debug, Clone, Copy, Deserialize)]
pub struct Versioned {
    pub version: u32,
}

pub const MAX_EXEC_OUTPUT: usize = 4096;

pub const MAX_LOG_CHUNK: usize = 4096;

pub const MAX_RESULT_CHUNK: usize = 32 * 1024;

pub const LOG_RETENTION_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuestRequest {
    pub version: u32,

    pub attempt_id: AttemptId,

    pub request_id: String,

    pub action: GuestAction,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum GuestAction {
    Checkpoint {
        version: u32,

        action: checkpoint::Action,
    },

    Capabilities,

    Hello,

    ManageFiles {
        user: String,
    },

    StageFiles {
        user: String,
    },

    MountVolumes {
        mounts: Vec<volume::Mount>,
    },

    // Syncs and freezes one mounted volume so the host can copy a consistent
    // image; the guest thaws it after thaw_after_ms if the host does not.
    FreezeVolume {
        device: u8,
        thaw_after_ms: u64,
    },

    ThawVolume {
        device: u8,
    },

    WorkspaceMount {
        binding: workspace::Mount,
    },

    WorkspaceMountStatus {
        grant: WorkspaceGrantId,
    },

    WorkspaceUnmount {
        grant: WorkspaceGrantId,

        force: bool,
    },

    Launch {
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        workspaces: Vec<workspace::RequiredMount>,

        argv: Vec<String>,

        env: BTreeMap<String, String>,

        settings: ProcessSettings,
    },

    Exec {
        argv: Vec<String>,

        #[serde(default)]
        overrides: ExecOverrides,
    },

    ExecSession {
        argv: Vec<String>,

        overrides: ExecOverrides,

        options: session::Options,

        #[serde(default)]
        initial_size: Option<session::Size>,
    },

    ExecStatus {
        exec_id: String,
    },

    Logs {
        offset: u64,
    },

    Status,

    Stop {
        grace_ms: u64,
    },

    AckExit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum ExitOutcome {
    Code(i32),

    Signal(i32),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum GuestState {
    Ready,

    FilesReady,

    Running {
        pid: u32,

        application_ready: bool,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        readiness: Option<readiness::Status>,
    },

    LaunchFailed {
        message: String,
    },

    Exited {
        outcome: ExitOutcome,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ExecState {
    Running,

    Exited {
        outcome: ExitOutcome,

        #[serde(with = "encoding")]
        stdout: Vec<u8>,

        #[serde(with = "encoding")]
        stderr: Vec<u8>,

        truncated: bool,
    },

    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GuestResponse {
    pub version: u32,

    pub attempt_id: AttemptId,

    pub result: GuestResult,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum GuestResult {
    Capabilities {
        workspace_mounts: bool,
    },

    Checkpoint {
        status: checkpoint::Status,
    },

    WorkspaceMount {
        version: u32,

        status: workspace::MountStatus,
    },

    WorkspacesPending {
        version: u32,

        message: String,
    },

    ExecSession {
        version: u32,
    },

    State {
        state: GuestState,
    },

    Exec {
        state: ExecState,
    },

    Logs {
        offset: u64,

        next_offset: u64,

        truncated: bool,

        #[serde(with = "encoding")]
        bytes: Vec<u8>,
    },

    Result {
        offset: u64,

        size: u64,

        #[serde(with = "encoding")]
        bytes: Vec<u8>,
    },

    NoResult,

    Accepted,

    Error {
        message: String,
    },
}

impl GuestResult {
    pub fn result_chunk(result: &[u8], requested: u64) -> Self {
        let offset = requested.min(result.len() as u64);
        let start = offset as usize;
        let end = result.len().min(start + MAX_RESULT_CHUNK);
        Self::Result {
            offset,
            size: result.len() as u64,
            bytes: result[start..end].to_vec(),
        }
    }

    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Result {
                offset,
                size,
                bytes,
            } if bytes.len() > MAX_RESULT_CHUNK
                || offset
                    .checked_add(bytes.len() as u64)
                    .is_none_or(|end| end > *size) =>
            {
                Err(Error::Invalid("invalid result chunk bounds"))
            }
            Self::Logs {
                offset,
                next_offset,
                bytes,
                ..
            } if bytes.len() > MAX_LOG_CHUNK
                || offset.checked_add(bytes.len() as u64) != Some(*next_offset) =>
            {
                Err(Error::Invalid("invalid guest log bounds"))
            }
            Self::Exec {
                state: ExecState::Exited { stdout, stderr, .. },
            } if stdout.len() > MAX_EXEC_OUTPUT || stderr.len() > MAX_EXEC_OUTPUT => {
                Err(Error::Invalid("guest exec output exceeds retention bound"))
            }
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_result_chunks_cover_the_result_in_order_and_reject_overruns() {
        let result: Vec<u8> = (0..MAX_RESULT_CHUNK * 2 + 7).map(|i| i as u8).collect();
        let mut joined = Vec::new();
        while let GuestResult::Result {
            offset,
            size,
            bytes,
        } = GuestResult::result_chunk(&result, joined.len() as u64)
        {
            assert_eq!((offset, size), (joined.len() as u64, result.len() as u64));
            if bytes.is_empty() {
                break;
            }
            joined.extend_from_slice(&bytes);
        }
        assert_eq!(joined, result);
        assert!(
            GuestResult::result_chunk(&result, u64::MAX)
                .validate()
                .is_ok()
        );
        for (offset, size, length) in [
            (0, 1, 2),
            (u64::MAX, u64::MAX, 1),
            (0, u64::MAX, MAX_RESULT_CHUNK + 1),
        ] {
            let chunk = GuestResult::Result {
                offset,
                size,
                bytes: vec![0; length],
            };
            assert!(chunk.validate().is_err());
        }
    }

    #[test]
    fn test_output_validation_rejects_overflow_inconsistent_offsets_and_excessive_buffers() {
        for (offset, next_offset, bytes) in [
            (u64::MAX, 0, vec![1]),
            (0, 2, vec![1]),
            (0, (MAX_LOG_CHUNK + 1) as u64, vec![1; MAX_LOG_CHUNK + 1]),
        ] {
            assert!(
                GuestResult::Logs {
                    offset,
                    next_offset,
                    bytes,
                    truncated: false
                }
                .validate()
                .is_err()
            );
        }
        assert!(
            GuestResult::Exec {
                state: ExecState::Exited {
                    outcome: ExitOutcome::Code(0),
                    stdout: vec![1; MAX_EXEC_OUTPUT + 1],
                    stderr: Vec::new(),
                    truncated: false
                }
            }
            .validate()
            .is_err()
        );
        assert!(
            GuestResult::Logs {
                offset: 8,
                next_offset: 9,
                bytes: vec![1],
                truncated: true
            }
            .validate()
            .is_ok()
        );
    }
}
