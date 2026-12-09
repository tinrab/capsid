use std::{
    fs::File,
    io::Read,
    os::{fd::AsFd, unix::fs::MetadataExt},
    path::Path,
};

use capsid_core::len_u64;
use rustix::{
    fs::{Mode, OFlags, open, openat},
    process,
};
use zeroize::Zeroizing;

use crate::{
    conversion::to_usize,
    error::{Error, Result},
};

const DENIED: &str = "a private file must be an owned bounded regular file with one link and no group or other access";

const FLAGS: OFlags = OFlags::RDONLY
    .union(OFlags::CLOEXEC)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::NONBLOCK);

// Reads a file that holds a credential or a key. The file must be a regular
// file reached without following a final link, owned by the effective user,
// with no group or other access and no setuid, setgid, or sticky bit, at most
// one link, and at most `max_bytes`. A second hard link would let a user who can
// write elsewhere on the filesystem keep or swap the file.
pub fn read_private(path: &Path, max_bytes: u64) -> Result<Zeroizing<Vec<u8>>> {
    read_checked(File::from(open(path, FLAGS, Mode::empty())?), max_bytes)
}

// As `read_private`, for `name` inside an already opened `directory`.
pub fn read_private_at(
    directory: impl AsFd,
    name: &Path,
    max_bytes: u64,
) -> Result<Zeroizing<Vec<u8>>> {
    read_checked(
        File::from(openat(directory, name, FLAGS, Mode::empty())?),
        max_bytes,
    )
}

fn read_checked(file: File, max_bytes: u64) -> Result<Zeroizing<Vec<u8>>> {
    let metadata = file.metadata()?;
    // No links means an atomic write replaced the file after it was opened;
    // the reader still holds the whole earlier version.
    if !metadata.is_file()
        || metadata.uid() != process::geteuid().as_raw()
        || metadata.mode() & 0o7077 != 0
        || metadata.nlink() > 1
        || metadata.len() > max_bytes
    {
        return Err(Error::denied(DENIED));
    }

    // Sized up front so the buffer never reallocates and leaves an unzeroed copy.
    let capacity = to_usize(metadata.len(), "private file length")?.saturating_add(1);
    let mut bytes = Zeroizing::new(Vec::with_capacity(capacity));
    file.take(max_bytes.saturating_add(1))
        .read_to_end(&mut bytes)?;
    if len_u64(bytes.len()) > max_bytes {
        return Err(Error::denied(DENIED));
    }
    Ok(bytes)
}
