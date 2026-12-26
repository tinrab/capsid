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

// A reply to a transfer request is a list of runs, each a byte that says what it
// is, its length, and its data. The cluster's artifact route allows a response
// of this size (dispatch::CHUNK_BYTES).
const REPLY_BYTES: usize = bytes_usize(MIB);

const DATA: u8 = 0;

const HOLE: u8 = 1;

const RUN_HEADER_BYTES: usize = 1 + 8;

// The most data that one reply carries.
pub const EXTENT_BYTES: usize = REPLY_BYTES - RUN_HEADER_BYTES;

// What a transfer request reads: the manifest that names the files, or one
// extent of a named file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Part {
    Manifest,

    File {
        name: String,
        // Where the extent ends at the latest.
        end: u64,
    },
}

// Answers a request at offset with as much of the file up to `end` as a reply
// holds. Holes travel as their lengths.
pub fn read_extent(path: &Path, offset: u64, end: u64) -> Result<Vec<u8>> {
    read_extent_from(&open_file(path)?, offset, end)
}

// `read_extent` from a file already open, which a holder keeps open so a
// reader's copy outlives the file's removal.
pub fn read_extent_from(file: &File, mut offset: u64, end: u64) -> Result<Vec<u8>> {
    let size = file.metadata()?.len().min(end);
    if offset >= size {
        return Err(Error::invalid(
            "transfer offset is past the end of its file",
        ));
    }

    let mut reply = Vec::new();
    while offset < size {
        let data = match seek(file, SeekFrom::Data(offset)) {
            Ok(data) => data.min(size),
            Err(Errno::NXIO) => size,
            Err(error) => return Err(error.into()),
        };
        let holes = if data > offset { RUN_HEADER_BYTES } else { 0 };
        let taken = reply.len() + holes + RUN_HEADER_BYTES;
        if taken >= REPLY_BYTES {
            break;
        }

        if data > offset {
            write_header(&mut reply, HOLE, data - offset);
            offset = data;
            if offset == size {
                break;
            }
        }

        let end = seek(file, SeekFrom::Hole(offset))?
            .min(size)
            .min(offset + len_u64(REPLY_BYTES - taken));
        write_header(&mut reply, DATA, end - offset);
        let start = reply.len();
        reply.resize(start + to_usize(end - offset, "transfer extent length")?, 0);
        file.read_exact_at(&mut reply[start..], offset)?;
        offset = end;
    }
    Ok(reply)
}

fn write_header(reply: &mut Vec<u8>, kind: u8, length: u64) {
    reply.push(kind);
    reply.extend_from_slice(&length.to_le_bytes());
}

// A reply from `read_extent`, taken apart.
#[derive(Debug)]
pub(crate) struct Extent<'a> {
    // The offset after it.
    pub(crate) next: u64,

    // Its data, by offset.
    pub(crate) data: Vec<(u64, &'a [u8])>,
}

impl<'a> Extent<'a> {
    // Reads the reply to a request at `offset` of a file of `size` bytes.
    pub(crate) fn parse(offset: u64, size: u64, mut reply: &'a [u8]) -> Result<Self> {
        let invalid = || Error::invalid("invalid transfer reply");
        let mut extent = Self {
            next: offset,
            data: Vec::new(),
        };
        while let Some((&kind, rest)) = reply.split_first() {
            let (length, rest) = rest.split_first_chunk::<8>().ok_or_else(invalid)?;
            let length = u64::from_le_bytes(*length);
            let next = extent.next.saturating_add(length);
            if length == 0 || next > size {
                return Err(invalid());
            }

            reply = match kind {
                DATA => {
                    let (data, rest) = rest
                        .split_at_checked(to_usize(length, "transfer extent length")?)
                        .ok_or_else(invalid)?;
                    extent.data.push((extent.next, data));
                    rest
                }
                HOLE => rest,
                _ => return Err(invalid()),
            };
            extent.next = next;
        }

        if extent.next == offset {
            return Err(invalid());
        }
        Ok(extent)
    }
}
