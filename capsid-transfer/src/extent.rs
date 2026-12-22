use std::{fs::File, os::unix::fs::FileExt, path::Path};

use capsid_core::{
    len_u64,
    units::{MIB, bytes_usize},
};
use capsid_error::{Error, Result};
use rustix::{
    fs::{SeekFrom, seek},
    io::Errno,
};
use serde::{Deserialize, Serialize};

use crate::{conversion::to_usize, files::open_file};

// A reply is a marker byte and its extent, within the 1 MiB that the cluster
// artifact route allows a response (dispatch::CHUNK_BYTES).
pub const EXTENT_BYTES: usize = bytes_usize(MIB) - 1;

pub(crate) const DATA: u8 = 0;

pub(crate) const HOLE: u8 = 1;

// What a transfer request reads: the manifest that names the files, or one
// extent of a named file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Part {
    Manifest,

    File { name: String },
}

// Answers a request at offset with one data extent of at most EXTENT_BYTES,
// or with the length of the hole there, so a sparse file travels as its data.
pub fn read_extent(path: &Path, offset: u64) -> Result<Vec<u8>> {
    read_extent_from(&open_file(path)?, offset)
}

// `read_extent` from a file already open, which a holder keeps open so a
// reader's copy outlives the file's removal.
pub fn read_extent_from(file: &File, offset: u64) -> Result<Vec<u8>> {
    let size = file.metadata()?.len();
    if offset >= size {
        return Err(Error::invalid(
            "transfer offset is past the end of its file",
        ));
    }

    let data = match seek(file, SeekFrom::Data(offset)) {
        Ok(data) => data.min(size),
        Err(Errno::NXIO) => size,
        Err(error) => return Err(error.into()),
    };
    if data > offset {
        let mut reply = vec![HOLE];
        reply.extend_from_slice(&(data - offset).to_le_bytes());
        return Ok(reply);
    }

    let end = seek(file, SeekFrom::Hole(offset))?
        .min(size)
        .min(offset + len_u64(EXTENT_BYTES));
    let mut reply = vec![DATA; 1 + to_usize(end - offset, "transfer extent length")?];
    file.read_exact_at(&mut reply[1..], offset)?;
    Ok(reply)
}

// The offset after a reply from read_extent, and the data it carries.
pub fn advance(offset: u64, size: u64, reply: &[u8]) -> Result<(u64, Option<&[u8]>)> {
    let (next, data) = match reply.split_first() {
        Some((&DATA, data)) if !data.is_empty() && data.len() <= EXTENT_BYTES => {
            (offset + len_u64(data.len()), Some(data))
        }
        Some((&HOLE, length)) => {
            let length = u64::from_le_bytes(
                length
                    .try_into()
                    .map_err(|_| Error::invalid("invalid transfer hole reply"))?,
            );
            if length == 0 {
                return Err(Error::invalid("invalid transfer hole reply"));
            }
            (offset.saturating_add(length), None)
        }
        _ => return Err(Error::invalid("invalid transfer reply")),
    };
    if next > size {
        return Err(Error::invalid(
            "transfer reply runs past the end of its file",
        ));
    }
    Ok((next, data))
}
