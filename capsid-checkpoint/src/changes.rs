use std::{fs::File, os::unix::fs::FileExt, path::Path};

use capsid_core::units::{MIB, bytes_usize};
use capsid_error::{Error, Result};
use capsid_host::secret::{Block, random_bytes};

use crate::conversion::to_usize;

const WRITE_BYTES: usize = bytes_usize(MIB);

// Fills the memory file for a snapshot of only what changed, and returns what
// each page holds that the VMM leaves as it is. It's random, so no page of the
// guest looks like it.
pub(crate) fn mark(memory: &Path) -> Result<Block> {
    let mark = Block::try_from(random_bytes(size_of::<Block>())?)
        .map_err(|_block| Error::internal("a page has another length"))?;
    let file = File::options().write(true).open(memory)?;
    let length = to_usize(file.metadata()?.len(), "guest memory")?;
    let marks = mark.repeat(WRITE_BYTES / mark.len());
    for offset in (0..length).step_by(WRITE_BYTES) {
        let written = WRITE_BYTES.min(length - offset);
        file.write_all_at(&marks[..written], capsid_core::len_u64(offset))?;
    }
    Ok(mark)
}
