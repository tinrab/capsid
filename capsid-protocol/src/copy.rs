use std::time::Duration;

use capsid_core::{
    encoding,
    units::{GIB, MIB},
};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, ContentDigest, Error, RequestId, Result, fs,
    path::{self, is_absolute},
};

pub const MAX_ACTIVE: usize = 2;

pub const TRANSFER_TIMEOUT: Duration = Duration::from_secs(300);

pub const MAX_HISTORY: usize = 256;

pub const MAX_PATH: usize = path::MAX_BYTES;

pub const MAX_ENTRIES: usize = 4096;

pub const MAX_BYTES: u64 = 256 * MIB;

// The largest layer a commit sends, the source limit an image import takes.
pub const MAX_LAYER_BYTES: u64 = 4 * GIB;

// A layer can hold gigabytes, so its transfer gets longer than a copy's.
pub const LAYER_TIMEOUT: Duration = Duration::from_mins(30);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub version: u32,

    pub attempt_id: AttemptId,

    pub request_id: RequestId,

    pub action: Action,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    Download {
        #[serde(with = "encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        path: Vec<u8>,
    },

    Upload {
        #[serde(with = "encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        path: Vec<u8>,

        identity: ContentDigest,

        durable: bool,
    },

    // The changes the running application made to its image, as an
    // uncompressed OCI layer: the guest answers `Ready`, a `Measured`, the
    // tar bytes, and `Complete`, and keeps the application paused meanwhile.
    Layer,

    // A directory the application wrote, as a tar of its directories, files,
    // and links: the guest answers as for `Layer`.
    Tree {
        #[serde(with = "encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        path: Vec<u8>,
    },

    // One operation on the running application's files: the guest answers
    // one `fs::Reply`, takes no copy slot, and keeps no receipt.
    Fs {
        operation: fs::Operation,
    },
}

impl Action {
    pub fn path(&self) -> Option<&[u8]> {
        match self {
            Self::Download { path } | Self::Upload { path, .. } | Self::Tree { path } => Some(path),
            Self::Layer | Self::Fs { .. } => None,
        }
    }

    pub fn deadline(&self) -> Duration {
        match self {
            Self::Layer | Self::Tree { .. } => LAYER_TIMEOUT,
            Self::Fs { .. } => fs::OPERATION_TIMEOUT,
            Self::Download { .. } | Self::Upload { .. } => TRANSFER_TIMEOUT,
        }
    }

    pub fn validate(&self) -> Result<()> {
        if let Self::Fs { operation } = self {
            return operation.validate();
        }

        let Some(path) = self.path() else {
            return Ok(());
        };
        if !is_absolute(path) || path.split(|byte| *byte == b'/').any(|part| part == b"..") {
            return Err(Error::invalid(
                "copy requires an absolute guest path without parent traversal",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub request_id: RequestId,

    pub identity: ContentDigest,

    pub entries: usize,

    pub bytes: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Response {
    Ready,

    Complete { receipt: Receipt },

    Rejected { message: String },

    Uncertain { message: String },
}

// What follows the `Ready` of a layer or a tree: the size and SHA-256 of the
// tar bytes after it, which for a layer is also its OCI digest and diff ID, or
// why the guest could not write the tar.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Measured {
    Ready { bytes: u64, digest: ContentDigest },

    Rejected { message: String },
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Ack {
    pub request_id: RequestId,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_actions_reject_parent_traversal_nulls_and_relative_paths() {
        for path in [
            b"relative".as_slice(),
            b"/../escape",
            b"/one/../two",
            b"/bad\0name",
        ] {
            assert!(
                Action::Download {
                    path: path.to_vec()
                }
                .validate()
                .is_err()
            );
        }
        assert!(
            Action::Download {
                path: b"/raw-\xff".to_vec()
            }
            .validate()
            .is_ok()
        );
    }

    #[test]
    fn test_upload_identities_must_be_sha256_digests() {
        for identity in ["A".repeat(64), "z".repeat(64), "a".repeat(63)] {
            let request = serde_json::json!({"kind":"upload","path":"Lw==","identity":format!("sha256:{identity}"),"durable":true});
            assert!(serde_json::from_value::<Action>(request).is_err());
        }
        let request = serde_json::json!({"kind":"upload","path":"Lw==","identity":format!("sha256:{}", "a".repeat(64)),"durable":true});
        assert!(serde_json::from_value::<Action>(request).is_ok());
    }
}
