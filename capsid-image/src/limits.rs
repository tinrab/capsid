use capsid_core::units::{GIB, MIB};
use capsid_protocol::builder::MAX_OUTPUT_BYTES;

// The largest archive that any runtime takes.
pub const MAX_SOURCE_BYTES: u64 = 64 * GIB;

pub const MAX_DOCUMENT_BYTES: u64 = MIB;

pub(crate) const MAX_LAYERS: usize = 128;

pub const MAX_INDEX_DESCRIPTORS: usize = 128;

pub const MAX_INDEX_DEPTH: usize = 4;

#[derive(Debug, Clone)]
pub struct ImageLimits {
    pub source_bytes: u64,

    pub expanded_bytes: u64,

    pub files: u64,

    pub layers: usize,
}

impl ImageLimits {
    // For an image that a builder VM writes to one ext4 disk.
    pub const DISK: Self = Self {
        source_bytes: 4 * GIB,
        expanded_bytes: MAX_OUTPUT_BYTES,
        files: 500_000,
        layers: MAX_LAYERS,
    };

    // For an image that is unpacked to a directory.
    pub const DIRECTORY: Self = Self {
        source_bytes: MAX_SOURCE_BYTES,
        expanded_bytes: 64 * GIB,
        files: 4_000_000,
        layers: MAX_LAYERS,
    };
}
