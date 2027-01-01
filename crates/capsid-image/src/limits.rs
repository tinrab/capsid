use capsid_core::units::{GIB, MIB};

// What an image and an archive of images may take. A builder VM writes the
// largest of them to a disk, and the other runtimes unpack it to a directory.
pub const MAX_SOURCE_BYTES: u64 = 64 * GIB;

pub(crate) const MAX_EXPANDED_BYTES: u64 = 64 * GIB;

pub(crate) const MAX_FILES: u64 = 4_000_000;

pub(crate) const MAX_LAYERS: usize = 128;

pub const MAX_DOCUMENT_BYTES: u64 = MIB;

pub const MAX_INDEX_DESCRIPTORS: usize = 128;

pub const MAX_INDEX_DEPTH: usize = 4;

// Every manifest of the largest index with every layer.
pub(crate) const MAX_TRANSPORT_ENTRIES: u64 = 20_000;
