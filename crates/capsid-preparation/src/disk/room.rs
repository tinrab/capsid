use std::time::Duration;

use capsid_core::units::MIB;
use capsid_model::image::Image;
use capsid_protocol::builder::BLOCK_SIZE;

const BASE_TIMEOUT: Duration = Duration::from_mins(3);

// A builder reads and writes every byte of its image, which on a loaded host
// goes no faster than this.
const BYTES_PER_SECOND: u64 = 4 * MIB;

const MIN_INPUT_BYTES: u64 = 96 * MIB;

const MIN_WORK_BYTES: u64 = 512 * MIB;

// The disks of a builder VM, which take all of their space at once. What the
// controller counted in the image bounds what it can take.
#[derive(Debug)]
pub(crate) struct Disks {
    // The image's blobs.
    pub(crate) input: u64,

    // Its unpacked files.
    pub(crate) work: u64,

    // The disk that comes out, before it's cut to its size.
    pub(crate) output: u64,
}

impl Disks {
    pub(crate) fn of(image: &Image) -> Self {
        let stored = image.stored_bytes();
        // A file takes whole blocks, and an inode and its share of a directory
        // take no more than another one.
        let expanded = image.expanded_bytes() + 2 * image.files() * BLOCK_SIZE;
        Self {
            input: (stored + stored / 16 + 64 * MIB)
                .next_multiple_of(MIB)
                .max(MIN_INPUT_BYTES),
            work: (expanded + expanded / 8 + 256 * MIB)
                .next_multiple_of(MIB)
                .max(MIN_WORK_BYTES),
            // What the builder adds to the files for the filesystem itself, and
            // some megabytes for rounding.
            output: (expanded + expanded / 4 + 32 * MIB).next_multiple_of(MIB),
        }
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.input + self.work + self.output
    }

    pub(crate) fn timeout(&self) -> Duration {
        BASE_TIMEOUT + Duration::from_secs(self.bytes() / BYTES_PER_SECOND)
    }
}
