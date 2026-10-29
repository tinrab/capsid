//! Bounded file-copy session setup and durable mutation receipts.

use serde::{Deserialize, Serialize};

/// File-copy capability and handshake version.
pub const VERSION: u32 = crate::VERSION;
/// Separate guest file-transfer service.
pub const PORT: u32 = 1028;
/// Maximum concurrent copy bodies per guest and daemon.
pub const MAX_ACTIVE: usize = 2;
/// Maximum duration of one connection, including its handshake and receipt.
pub const DEADLINE_SECS: u64 = 300;
/// Maximum retained upload operations per instance's private disk.
pub const MAX_HISTORY: usize = 256;

/// Authenticated command for the selected boot, containing guest paths only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    /// Service version.
    pub version: u32,
    /// Expected immutable boot identity.
    pub attempt_id: String,
    /// Stable upload identity. Downloads do not mutate guest files.
    pub request_id: String,
    /// Direction and guest path.
    pub action: Action,
}

/// Immutable operation input. Upload retries also bind the complete tree identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    /// Read a guest file, directory, or link.
    Download {
        /// Selected guest path.
        path: Vec<u8>,
    },
    /// Publish a verified tree into the guest filesystem.
    Upload {
        /// Selected guest destination.
        path: Vec<u8>,
        /// Complete source manifest and payload identity.
        identity: String,
    },
}

/// A confirmed result. Downloads confirm transmission; local publication is
/// separately owned and reported by the invoking client.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    /// Original operation identity.
    pub request_id: String,
    /// Verified tree identity.
    pub identity: String,
    /// Entries copied, including the selected root.
    pub entries: usize,
    /// Regular-file payload bytes.
    pub bytes: u64,
}

/// Session setup and completion responses.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Response {
    /// The connection can now carry a typed snapshot.
    Ready,
    /// A durable upload result or completed download stream.
    Complete {
        /// Confirmed result.
        receipt: Receipt,
    },
    /// No mutation was started by this connection.
    Rejected {
        /// Bounded operator diagnostic.
        message: String,
    },
    /// Publication may have changed files. The original request must not replay.
    Uncertain {
        /// Bounded diagnostic, with the original identity retained.
        message: String,
    },
}

/// Receipt acknowledgement prevents transport close from racing its final bytes.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ack {
    /// Receipt identity actually read by the client.
    pub request_id: String,
}
