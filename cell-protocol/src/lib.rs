use std::{
    collections::BTreeMap,
    io::{self, Read, Write},
};

use serde::{Deserialize, Serialize, de::DeserializeOwned};

mod process;

pub use process::{ExecOverrides, ProcessSettings, ReadinessProbe, StopSignal};

pub mod boot;
pub mod checkpoint;
pub mod copy;
pub mod digest;
#[cfg(unix)]
pub mod forwarding;
pub mod guest;
pub mod readiness;
pub mod session;
pub mod volume;
pub mod workspace;

pub const VERSION: u32 = 4;

pub const GUEST_PORT: u32 = 1024;

pub const MAX_FRAME_BYTES: usize = 64 * 1024;

pub const MAX_EXEC_OUTPUT: usize = 4096;

pub const MAX_LOG_CHUNK: usize = 4096;

pub const LOG_RETENTION_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuestRequest {
    pub version: u32,

    pub attempt_id: String,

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

    MountVolumes {
        mounts: Vec<volume::Mount>,
    },

    WorkspaceMount {
        binding: workspace::Mount,
    },

    WorkspaceMountStatus {
        grant: String,
    },

    WorkspaceUnmount {
        grant: String,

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

        stdout: Vec<u8>,

        stderr: Vec<u8>,

        truncated: bool,
    },

    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GuestResponse {
    pub version: u32,

    pub attempt_id: String,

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

        bytes: Vec<u8>,
    },

    Accepted,

    Error {
        message: String,
    },
}

impl GuestResult {
    pub fn validate_output(&self) -> io::Result<()> {
        match self {
            Self::Logs {
                offset,
                next_offset,
                bytes,
                ..
            } if bytes.len() > MAX_LOG_CHUNK
                || offset.checked_add(bytes.len() as u64) != Some(*next_offset) =>
            {
                Err(io::Error::other("invalid guest log bounds"))
            }
            Self::Exec {
                state: ExecState::Exited { stdout, stderr, .. },
            } if stdout.len() > MAX_EXEC_OUTPUT || stderr.len() > MAX_EXEC_OUTPUT => Err(
                io::Error::other("guest exec output exceeds retention bound"),
            ),
            _ => Ok(()),
        }
    }
}

pub fn read_frame<T: DeserializeOwned>(reader: &mut impl Read) -> io::Result<T> {
    let mut length = [0; 4];
    reader.read_exact(&mut length)?;
    let length = u32::from_be_bytes(length) as usize;
    if length == 0 || length > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid frame length",
        ));
    }

    let mut bytes = vec![0; length];
    reader.read_exact(&mut bytes)?;
    serde_json::from_slice(&bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

pub fn write_frame<T: Serialize>(writer: &mut impl Write, value: &T) -> io::Result<()> {
    let bytes = serde_json::to_vec(value).map_err(io::Error::other)?;
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "frame exceeds protocol limit",
        ));
    }

    writer.write_all(&(bytes.len() as u32).to_be_bytes())?;
    writer.write_all(&bytes)?;
    writer.flush()
}

#[cfg(test)]
mod tests {
    use super::*;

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
                .validate_output()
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
            .validate_output()
            .is_err()
        );
        assert!(
            GuestResult::Logs {
                offset: 8,
                next_offset: 9,
                bytes: vec![1],
                truncated: true
            }
            .validate_output()
            .is_ok()
        );
    }

    #[test]
    fn test_rejects_an_oversized_length_before_reading_the_body() {
        let header = (MAX_FRAME_BYTES as u32 + 1).to_be_bytes();
        let result = read_frame::<GuestRequest>(&mut header.as_slice());
        assert_eq!(
            result.err().map(|e| e.kind()),
            Some(io::ErrorKind::InvalidData)
        );
    }

    #[test]
    fn test_truncated_frames_are_not_treated_as_requests() {
        let result = read_frame::<GuestRequest>(&mut [0, 0, 0, 8, b'{'].as_slice());
        assert_eq!(
            result.err().map(|e| e.kind()),
            Some(io::ErrorKind::UnexpectedEof)
        );
    }
}
