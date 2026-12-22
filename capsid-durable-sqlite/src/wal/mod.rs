use std::{
    collections::BTreeMap,
    fs::File,
    io::{BufReader, Read, Seek, SeekFrom},
    mem,
    path::Path,
};

use capsid_core::IgnoreNotFound as _;
use capsid_protocol::durable::Page;

use crate::{
    conversion::to_usize,
    error::{Error, Result},
};

// The layout of SQLite's write-ahead log (https://sqlite.org/fileformat.html,
// "The WAL File Format"): a 32-byte header, then frames of a 24-byte header
// and one page each.
const HEADER_BYTES: u64 = 32;

const FRAME_HEADER_BYTES: u64 = 24;

const MAGIC: [u32; 2] = [0x377f_0682, 0x377f_0683];

// The pages of the whole transactions in a log after an offset.
#[derive(Debug, Default)]
pub struct Frames {
    // Each page once, its last version, in page order.
    pub pages: Vec<Page>,

    // The database's length in pages after the last transaction.
    pub size_pages: u32,

    // Where the next read starts: after the last commit frame read.
    pub end: u64,
}

fn word(bytes: &[u8], at: usize) -> u32 {
    let mut word = [0; 4];
    word.copy_from_slice(&bytes[at..at + 4]);
    u32::from_be_bytes(word)
}

// The frames of the transactions committed after offset `from` of the log at
// `path`. A frame of a transaction not yet committed, or one left from
// before the log restarted, which carries other salts, ends the read.
pub fn read(path: &Path, from: u64, page_size: u32) -> Result<Frames> {
    let unchanged = Frames {
        end: from,
        ..Frames::default()
    };
    let Some(file) = File::open(path).ignore_not_found()? else {
        return Ok(unchanged);
    };
    let length = file.metadata()?.len();
    if length < HEADER_BYTES {
        return Ok(unchanged);
    }

    let mut file = BufReader::new(file);
    let mut header = [0; 32];
    file.read_exact(&mut header)?;
    if !MAGIC.contains(&word(&header, 0)) {
        return Err(Error::LogHeader);
    }

    let found = word(&header, 8);
    if found != page_size {
        return Err(Error::PageSize {
            expected: page_size,
            found,
        });
    }

    let salts = &header[16..24];
    let page = to_usize(page_size, "page size")?;
    let frame = FRAME_HEADER_BYTES + u64::from(page_size);
    let mut at = from.max(HEADER_BYTES);
    file.seek(SeekFrom::Start(at))?;
    let mut committed = BTreeMap::new();
    let mut open = Vec::new();
    let mut result = unchanged;
    let mut frame_header = [0; 24];
    while at + frame <= length {
        file.read_exact(&mut frame_header)?;
        if &frame_header[8..16] != salts {
            break;
        }

        let mut data = vec![0; page];
        file.read_exact(&mut data)?;
        at += frame;
        open.push((word(&frame_header, 0), data));
        let size = word(&frame_header, 4);
        if size != 0 {
            committed.extend(mem::take(&mut open));
            result.size_pages = size;
            result.end = at;
        }
    }

    result.pages = committed
        .into_iter()
        .filter(|(number, _)| *number <= result.size_pages)
        .map(|(number, data)| Page { number, data })
        .collect();
    Ok(result)
}

#[cfg(test)]
mod tests;
