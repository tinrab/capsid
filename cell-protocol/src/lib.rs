//! Bounded, versioned messages shared by the host and guest runtime.

use std::{
    collections::BTreeMap,
    io::{self, Read, Write},
};

use serde::{Deserialize, Serialize, de::DeserializeOwned};

mod process;
pub use process::{ExecOverrides, ProcessSettings, ReadinessProbe, StopSignal};

pub mod checkpoint;
pub mod copy;
pub mod digest;
#[cfg(unix)]
pub mod forwarding;
pub mod readiness;
pub mod session;
pub mod volume;
pub mod workspace;

/// Protocol version understood by this release.
pub const VERSION: u32 = 2;
/// Guest boot-time network capability, independent of management RPC.
pub const EGRESS_VERSION: u32 = 1;
/// Guest support for private IPv4 TCP service networking independent of internet egress.
pub const PRIVATE_NETWORK_VERSION: u32 = 1;
/// Guest management port. The host uses Firecracker's Unix-to-vsock transport.
pub const GUEST_PORT: u32 = 1024;
/// Maximum encoded JSON payload, checked before allocating a received frame.
pub const MAX_FRAME_BYTES: usize = 64 * 1024;
/// Maximum output bytes per stream retained for a noninteractive exec.
pub const MAX_EXEC_OUTPUT: usize = 4096;
/// Fresh filesystem-template boot resets Cell copy state and guest machine identity.
pub const FILESYSTEM_TEMPLATE_VERSION: u32 = 1;
/// Maximum guest log bytes returned in one response.
pub const MAX_LOG_CHUNK: usize = 4096;
/// Maximum retained application history available from the phase-one runtime.
pub const LOG_RETENTION_BYTES: usize = 64 * 1024;

/// One request scoped to a specific boot. IDs must remain stable across retries.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuestRequest {
    /// Wire protocol version.
    pub version: u32,
    /// Expected boot identity, provisioned through the kernel command line.
    pub attempt_id: String,
    /// Idempotency identity for this operation.
    pub request_id: String,
    /// Requested action.
    pub action: GuestAction,
}

/// Actions available inside one guest. No action grants host network access.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum GuestAction {
    /// Quiesce a session or rebind a restored guest without restarting its application.
    Checkpoint {
        /// Independent checkpoint capability version.
        version: u32,
        /// Explicit barrier transition.
        action: checkpoint::Action,
    },
    /// Query optional guest services without creating a process.
    Capabilities,
    /// Negotiate readiness without launching the application.
    Hello,
    /// Enable file operations without starting an application in a management boot.
    ManageFiles {
        /// Original immutable application user specification.
        user: String,
    },
    /// Mount explicitly attached block devices before launch or file management.
    MountVolumes {
        /// Immutable boot-time binding set.
        mounts: Vec<volume::Mount>,
    },
    /// Install one execution-scoped workspace without restarting the application.
    WorkspaceMount {
        /// Immutable identity, access hint, and reserved target.
        binding: workspace::Mount,
    },
    /// Inspect an existing mount, including a retained cleanup receipt.
    WorkspaceMountStatus {
        /// Immutable execution-scoped grant identity.
        grant: String,
    },
    /// Clean up an owned client mount without changing storage authority.
    WorkspaceUnmount {
        /// Immutable execution-scoped grant identity.
        grant: String,
        /// Explicitly discard the guest mount after storage-side revocation.
        force: bool,
    },
    /// Launch the configured main process once.
    Launch {
        /// Required logical mounts, checked before accepting the launch request.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        workspaces: Vec<workspace::RequiredMount>,
        /// Argument array, including the executable.
        argv: Vec<String>,
        /// Environment supplied to the application.
        env: BTreeMap<String, String>,
        /// Identity, directory, signal, and explicit readiness settings.
        settings: ProcessSettings,
    },
    /// Create a separate process in the application's filesystem.
    Exec {
        /// Argument array, including the executable.
        argv: Vec<String>,
        /// Optional changes to the main process's resolved launch context.
        #[serde(default)]
        overrides: ExecOverrides,
    },
    /// Create a retained streaming command, independently of its attachments.
    ExecSession {
        /// Executable and arguments.
        argv: Vec<String>,
        /// Image-local process overrides.
        overrides: ExecOverrides,
        /// Immutable input and terminal choices.
        options: session::Options,
        /// Initial terminal dimensions. Retries resize through their attachment.
        #[serde(default)]
        initial_size: Option<session::Size>,
    },
    /// Query an earlier exec creation by its stable identity.
    ExecStatus {
        /// Request ID used to create that exec process.
        exec_id: String,
    },
    /// Retrieve bounded application output.
    Logs {
        /// Absolute byte offset requested by the host.
        offset: u64,
    },
    /// Inspect the main application's state.
    Status,
    /// Signal the application, followed by forced shutdown after a deadline.
    Stop {
        /// Maximum grace period, capped by the guest runtime.
        grace_ms: u64,
    },
    /// Confirm the host persisted the application's exit result.
    AckExit,
}

/// A process's confirmed exit result.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum ExitOutcome {
    /// Normal process exit code.
    Code(i32),
    /// Terminating Unix signal.
    Signal(i32),
}

/// Main-application lifecycle within a boot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum GuestState {
    /// Agent is ready, but the main process has not been launched.
    Ready,
    /// A management boot has enabled file operations and cannot launch the app.
    FilesReady,
    /// Main process is alive. Application readiness is reported separately.
    Running {
        /// Guest process ID.
        pid: u32,
        /// Whether an explicitly configured application probe has succeeded.
        application_ready: bool,
        /// Detailed configured readiness observation, absent for legacy guests.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        readiness: Option<readiness::Status>,
    },
    /// A launch error occurred before the requested executable ran.
    LaunchFailed {
        /// Diagnostic suitable for operator output.
        message: String,
    },
    /// Main process exited and its output pipes have drained.
    Exited {
        /// Confirmed exit result.
        outcome: ExitOutcome,
    },
}

/// State of an idempotently created noninteractive process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ExecState {
    /// Command still runs or its output pipes are draining.
    Running,
    /// Command result is retained for retries during this boot.
    Exited {
        /// Confirmed exit result.
        outcome: ExitOutcome,
        /// Retained stdout bytes.
        stdout: Vec<u8>,
        /// Retained stderr bytes.
        stderr: Vec<u8>,
        /// At least one stream exceeded its retention bound.
        truncated: bool,
    },
    /// The agent has no record of this execution. Do not silently rerun it.
    Unknown,
}

/// Responses include the boot identity even for errors.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GuestResponse {
    /// Current wire version.
    pub version: u32,
    /// Actual boot identity.
    pub attempt_id: String,
    /// Result of the requested action.
    pub result: GuestResult,
}

/// One bounded reply. Large streams are retrieved in multiple requests.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum GuestResult {
    /// Optional services supported by this boot.
    Capabilities {
        /// Optional fresh filesystem-template boot initialization.
        #[serde(default)]
        filesystem_template_version: Option<u32>,
        /// Optional full-session checkpoint barrier and attempt rebinding capability.
        #[serde(default)]
        checkpoint_version: Option<u32>,
        /// Streaming exec wire version.
        exec_session_version: u32,
        /// Optional file-copy service, absent in older management-v2 runtimes.
        #[serde(default)]
        file_copy_version: Option<u32>,
        /// Optional stopped-instance file-management mode.
        #[serde(default)]
        file_management_version: Option<u32>,
        /// Optional boot-time local block-volume mounts.
        #[serde(default)]
        volume_mount_version: Option<u32>,
        /// HTTP readiness monitoring and publication-gating capability.
        #[serde(default)]
        readiness_version: Option<u32>,
        /// Optional dynamic shared-workspace mounts from the trusted runtime.
        #[serde(default)]
        workspace_mount_version: Option<u32>,
    },
    /// Acknowledgement of checkpoint quiescence, identity binding, or resume.
    Checkpoint {
        /// Actual guest barrier state.
        status: checkpoint::Status,
    },
    /// Current guest observation for one immutable workspace mount.
    WorkspaceMount {
        /// Independent dynamic mount protocol version.
        version: u32,
        /// Identity, lifecycle, and diagnostic.
        status: workspace::MountStatus,
    },
    /// Launch has not been accepted because a required mount is unavailable.
    WorkspacesPending {
        /// Dynamic workspace capability used for the startup check.
        version: u32,
        /// Bounded explanation for the first missing or unavailable attachment.
        message: String,
    },
    /// A streaming command was created, or an identical creation was retried.
    ExecSession {
        /// Streaming exec wire version.
        version: u32,
    },
    /// Main application state.
    State {
        /// Current observation.
        state: GuestState,
    },
    /// Exec result or current status.
    Exec {
        /// Current observation.
        state: ExecState,
    },
    /// A slice of application output, with explicit retention boundaries.
    Logs {
        /// First byte offset included in this reply.
        offset: u64,
        /// Offset immediately after the returned data.
        next_offset: u64,
        /// Requested bytes fell outside retained history.
        truncated: bool,
        /// Bounded output chunk.
        bytes: Vec<u8>,
    },
    /// Idempotent action was accepted.
    Accepted,
    /// Invalid request, unsupported version, or failed process creation.
    Error {
        /// Operator-facing diagnostic. Never includes secret environment values.
        message: String,
    },
}

impl GuestResult {
    /// Validate output sizes and byte offsets after crossing a transport boundary.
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

/// Read a length-prefixed JSON frame, bounding allocation before parsing.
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

/// Write one bounded JSON frame.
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
    fn output_validation_rejects_overflow_inconsistent_offsets_and_excessive_buffers() {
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
    fn rejects_an_oversized_length_before_reading_the_body() {
        let header = (MAX_FRAME_BYTES as u32 + 1).to_be_bytes();
        let result = read_frame::<GuestRequest>(&mut header.as_slice());
        assert_eq!(
            result.err().map(|e| e.kind()),
            Some(io::ErrorKind::InvalidData)
        );
    }

    #[test]
    fn truncated_frames_are_not_treated_as_requests() {
        let result = read_frame::<GuestRequest>(&mut [0, 0, 0, 8, b'{'].as_slice());
        assert_eq!(
            result.err().map(|e| e.kind()),
            Some(io::ErrorKind::UnexpectedEof)
        );
    }
}
