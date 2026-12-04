use capsid_protocol::builder::MAX_OUTPUT_BYTES;
use serde::{Deserialize, Serialize};

pub const MAX_SOURCE_BYTES: u64 = 4 * 1024 * 1024 * 1024;

pub const MAX_DOCUMENT_BYTES: u64 = 1024 * 1024;

pub(crate) const MAX_LAYERS: usize = 128;

pub const MAX_INDEX_DESCRIPTORS: usize = 128;

pub const MAX_INDEX_DEPTH: usize = 4;

pub(crate) const MAX_FILES: u64 = 500_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImageLimits {
    pub source_bytes: u64,

    pub expanded_bytes: u64,

    pub files: u64,

    pub layers: usize,
}

impl Default for ImageLimits {
    fn default() -> Self {
        Self {
            source_bytes: MAX_SOURCE_BYTES,
            expanded_bytes: MAX_OUTPUT_BYTES,
            files: MAX_FILES,
            layers: MAX_LAYERS,
        }
    }
}
