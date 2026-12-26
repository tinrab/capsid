mod agent;
pub mod boot;
pub mod builder;
pub mod check;
pub mod checkpoint;
pub mod claim;
pub mod console;
mod conversion;
pub mod copy;
mod digest;
pub mod durable;
pub mod entries;
mod error;
pub mod forwarding;
mod frame;
pub mod fs;
pub mod guest;
pub mod identity;
mod ids;
pub mod image;
pub mod lifecycle;
pub mod name;
pub mod network;
pub mod path;
pub mod ports;
mod process;
pub mod reason;
pub mod secrets;
pub mod session;
pub mod stream;
pub mod time;
pub mod volume;
pub mod workspace;

use serde::Deserialize;

pub use agent::{
    ExecState, ExitOutcome, GuestAction, GuestRequest, GuestResponse, GuestResult, GuestState,
    LOG_RETENTION_BYTES, MAX_EXEC_OUTPUT, MAX_LOG_CHUNK, MAX_RESULT_CHUNK,
};
pub use digest::{ContentDigest, DigestError, Hasher, HashingReader, HashingWriter, HexDigest};
pub use error::{Error, Result};
pub use frame::{
    FrameDecoder, MAX_FRAME_BYTES, decode_frame, encode_frame, read_bounded, read_frame,
    read_frame_body, write_frame,
};
pub use ids::{
    AttemptId, CheckpointId, DurableClassId, InstanceId, RequestId, SecretId, StreamId,
    WorkspaceAttachmentId, WorkspaceGrantId, WorkspaceId,
};
pub use name::{Name, SecretName, Selector};
pub use process::{
    CommandProbe, ExecOverrides, HttpProbe, MAX_ARG_BYTES, MAX_ARGS, MAX_ENVIRONMENT,
    MAX_ENVIRONMENT_NAME_BYTES, MAX_ENVIRONMENT_VALUE_BYTES, MAX_USER_BYTES, Probe,
    ProcessSettings, Signal, TcpProbe, Timing, is_environment_name, validate_process_input,
};

pub const VERSION: u32 = 15;

// The journal a workspace's guest keeps on its volume.
pub const WORKSPACE_JOURNAL: u32 = 1;

// Every guest request and response of every version starts with its version.
// A peer reads it alone first, so it can name a mismatch instead of failing to
// parse a message whose shape changed.
// no-slop-allow: require-deny-unknown-fields -- it reads the version from the start of any message
#[derive(Debug, Clone, Copy, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Versioned {
    pub version: u32,
}
