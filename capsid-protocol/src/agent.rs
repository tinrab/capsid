use std::{collections::BTreeMap, fmt};

use capsid_core::{
    Category, encoding, is_default, len_u64,
    units::{KIB, bytes_usize},
};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, Error, ExecOverrides, ProcessSettings, Result, WorkspaceGrantId, check, checkpoint,
    claim,
    identity::Delivery,
    lifecycle::{Phase, SidecarStatus},
    secrets, session,
    time::UnixMillis,
    volume, workspace,
};

pub const MAX_EXEC_OUTPUT: usize = bytes_usize(4 * KIB);

pub const MAX_LOG_CHUNK: usize = bytes_usize(4 * KIB);

pub const MAX_RESULT_CHUNK: usize = bytes_usize(32 * KIB);

pub const LOG_RETENTION_BYTES: usize = bytes_usize(64 * KIB);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct GuestRequest {
    pub version: u32,

    pub attempt_id: AttemptId,

    pub request_id: String,

    pub action: GuestAction,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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

    // Mounts the drives, and makes the empty directories where the application
    // writes new versions of datasets.
    MountVolumes {
        layout: volume::Layout,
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

        settings: Box<ProcessSettings>,

        #[serde(default, skip_serializing_if = "Delivery::is_empty")]
        identity: Delivery,

        #[serde(default, skip_serializing_if = "secrets::Delivery::is_empty")]
        secrets: secrets::Delivery,
    },

    // Gives a running pool member to a claim, which the request ID names.
    Arm {
        settings: Box<claim::Settings>,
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

    // Whether anyone uses the sandbox, for one that sleeps when idle.
    Activity,

    Stop {
        grace_ms: u64,
    },

    // Tells the programs that the host will stop the sandbox once one of them
    // answers, or at `deadline_at`.
    Stopping {
        reason: String,

        deadline_at: UnixMillis,
    },

    AckExit,

    // Lets an application go on that stopped itself after its setup.
    Continue,

    // Steps the wall clock, for a fault.
    StepClock {
        offset_ms: i64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum ExitOutcome {
    Code(i32),

    Signal(i32),

    // The agent stopped the application after its liveness check failed.
    Unhealthy,
}

impl ExitOutcome {
    pub fn succeeded(self) -> bool {
        self == Self::Code(0)
    }
}

impl fmt::Display for ExitOutcome {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Code(code) => write!(formatter, "exit status {code}"),
            Self::Signal(signal) => write!(formatter, "signal {signal}"),
            Self::Unhealthy => formatter.write_str("a failed liveness check"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum GuestState {
    Ready,

    FilesReady,

    // Init steps run, or sidecars are not ready yet.
    Starting {
        phase: Phase,
    },

    Running {
        pid: u32,

        application_ready: bool,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        readiness: Option<check::Status>,

        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        sidecars: Vec<SidecarStatus>,

        // The application is set up and waits for `GuestAction::Continue`.
        #[serde(default, skip_serializing_if = "is_default")]
        set_up: bool,
    },

    LaunchFailed {
        message: String,
    },

    InitFailed {
        message: String,
    },

    Exited {
        outcome: ExitOutcome,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExecState {
    Running,

    Exited {
        outcome: ExitOutcome,

        #[serde(with = "encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        stdout: Vec<u8>,

        #[serde(with = "encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        stderr: Vec<u8>,

        truncated: bool,
    },

    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct GuestResponse {
    pub version: u32,

    pub attempt_id: AttemptId,

    pub result: GuestResult,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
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

    // The launch waits for its workload identity credentials or secrets.
    CredentialsPending {
        message: String,
    },

    ExecSession {
        version: u32,
    },

    State {
        state: GuestState,
    },

    // A command or exec session runs, a program holds the guest awake, or a
    // connection from outside is open.
    Activity {
        busy: bool,
    },

    Exec {
        state: ExecState,
    },

    Logs {
        offset: u64,

        next_offset: u64,

        truncated: bool,

        #[serde(with = "encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        bytes: Vec<u8>,
    },

    Result {
        offset: u64,

        size: u64,

        #[serde(with = "encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        bytes: Vec<u8>,
    },

    NoResult,

    // A part of a call's stream, as a worker has it.
    Stream {
        offset: u64,

        #[serde(with = "encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        bytes: Vec<u8>,
    },

    Accepted,

    Error {
        category: Category,

        message: String,
    },
}

impl GuestResult {
    pub fn result_chunk(result: &[u8], requested: u64) -> Self {
        let start = usize::try_from(requested)
            .map_or(result.len(), |requested| requested.min(result.len()));
        let end = result.len().min(start + MAX_RESULT_CHUNK);
        Self::Result {
            offset: len_u64(start),
            size: len_u64(result.len()),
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
                    .checked_add(len_u64(bytes.len()))
                    .is_none_or(|end| end > *size) =>
            {
                Err(Error::invalid("invalid result chunk bounds"))
            }
            Self::Logs {
                offset,
                next_offset,
                bytes,
                ..
            } if bytes.len() > MAX_LOG_CHUNK
                || offset.checked_add(len_u64(bytes.len())) != Some(*next_offset) =>
            {
                Err(Error::invalid("invalid guest log bounds"))
            }
            Self::Exec {
                state: ExecState::Exited { stdout, stderr, .. },
            } if stdout.len() > MAX_EXEC_OUTPUT || stderr.len() > MAX_EXEC_OUTPUT => {
                Err(Error::invalid("guest exec output exceeds retention bound"))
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
        let result: Vec<u8> = (0..=u8::MAX)
            .cycle()
            .take(MAX_RESULT_CHUNK * 2 + 7)
            .collect();
        let mut joined = Vec::new();
        while let GuestResult::Result {
            offset,
            size,
            bytes,
        } = GuestResult::result_chunk(&result, len_u64(joined.len()))
        {
            assert_eq!(
                (offset, size),
                (len_u64(joined.len()), len_u64(result.len()))
            );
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
            (0, len_u64(MAX_LOG_CHUNK + 1), vec![1; MAX_LOG_CHUNK + 1]),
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
