use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    time::{Duration, Instant},
};

use capsid_core::len_u64;
use rustix::fs::OFlags;

use crate::error::{Error, Result};

const COPY_BUFFER_BYTES: usize = 1024 * 1024;

// Creates a file that did not exist, readable only by its owner; a symlink at
// the path fails the open.
pub fn create_private(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(OFlags::NOFOLLOW.bits().cast_signed())
        .open(path)
}

// Copies exactly `size` bytes and hands each chunk to `inspect`. A source that
// grows or shrinks while it is copied fails, and so does a copy that outlives
// `timeout`.
pub fn copy_exact(
    source: &mut impl Read,
    output: &mut impl Write,
    size: u64,
    timeout: Duration,
    what: &str,
    mut inspect: impl FnMut(&[u8]),
) -> Result<()> {
    let deadline = Instant::now() + timeout;
    let mut source = Read::take(source, size.saturating_add(1));
    let mut buffer = vec![0; COPY_BUFFER_BYTES];
    let mut copied = 0_u64;
    loop {
        if Instant::now() >= deadline {
            return Err(Error::timed_out(format!("{what} copy deadline expired")));
        }

        let count = source.read(&mut buffer)?;
        if count == 0 {
            break;
        }

        copied = copied.saturating_add(len_u64(count));
        if copied > size {
            return Err(Error::invalid(format!("{what} grew during the copy")));
        }

        output.write_all(&buffer[..count])?;
        inspect(&buffer[..count]);
    }

    if copied != size {
        return Err(Error::invalid(format!("{what} changed during the copy")));
    }
    Ok(())
}
