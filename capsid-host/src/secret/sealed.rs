use std::{
    fs::File,
    io::{self, Read, Write},
    os::unix::fs::FileExt,
};

use capsid_core::{frame, len_u64};
use rustix::{
    fs::{SeekFrom, seek},
    io::Errno,
};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    conversion::to_usize,
    error::{Error, Result},
    secret::{Context, ENVELOPE_OVERHEAD, MAX_SECRET_BYTES, SealingKey, Value},
};

// What each record adds to its chunk: the flags, the length prefix, and the
// envelope's header, nonce, and tag.
const RECORD_OVERHEAD: usize = 1 + frame::HEADER_BYTES + ENVELOPE_OVERHEAD;

// A sealed record's envelope: up to one chunk and what seals it.
const MAX_RECORD_BYTES: usize = MAX_SECRET_BYTES + ENVELOPE_OVERHEAD;

const MAGIC: &[u8; 8] = b"CAPSIDF1";

const LAST: u8 = 1;

const ZEROS: u8 = 2;

// What a sealed stream's records are bound to, so a record opens only at its
// place in the stream it was written for.
#[derive(Debug, Clone, Copy)]
pub enum Binding {
    // The payload of a controller snapshot, which has no zero runs.
    Snapshot { authority: Uuid, snapshot: Uuid },

    // File `file` of the artifact `artifact`, such as a checkpoint's memory.
    File { artifact: Uuid, file: u8 },
}

impl Binding {
    fn context(self, index: u64, flags: u8) -> Result<Context> {
        let last = flags & LAST != 0;
        let zeros = flags & ZEROS != 0;
        match self {
            Self::Snapshot { .. } if zeros => Err(Error::invalid("invalid sealed record")),
            Self::Snapshot {
                authority,
                snapshot,
            } => Context::snapshot_chunk(authority, snapshot, index, last),
            Self::File { artifact, file } => {
                Context::file_record(artifact, file, index, zeros, last)
            }
        }
    }
}

enum Pending {
    Data(Zeroizing<Vec<u8>>),
    Zeros(u64),
}

// Writes a stream of records, each a chunk of at most 64 KiB or a run of
// zeros, sealed with its index and whether it is the last one, so records
// can't be moved between streams, reordered, or cut off. One record is held
// back until the next shows whether it is the last.
pub struct SealedWriter<'a, W> {
    out: W,
    key: &'a SealingKey,
    binding: Binding,
    index: u64,
    pending: Option<Pending>,
}

impl<'a, W: Write> SealedWriter<'a, W> {
    pub fn new(out: W, key: &'a SealingKey, binding: Binding) -> Self {
        Self {
            out,
            key,
            binding,
            index: 0,
            pending: None,
        }
    }

    pub fn data(&mut self, chunk: &[u8]) -> Result<()> {
        if chunk.len() > MAX_SECRET_BYTES {
            return Err(Error::invalid("a sealed chunk exceeds 64 KiB"));
        }

        self.flush(false)?;
        self.pending = Some(Pending::Data(Zeroizing::new(chunk.to_vec())));
        Ok(())
    }

    pub fn zeros(&mut self, length: u64) -> Result<()> {
        if let Some(Pending::Zeros(pending)) = &mut self.pending {
            *pending = pending.saturating_add(length);
            return Ok(());
        }

        self.flush(false)?;
        self.pending = Some(Pending::Zeros(length));
        Ok(())
    }

    pub fn finish(mut self) -> Result<W> {
        if self.pending.is_none() {
            self.pending = Some(Pending::Data(Zeroizing::new(Vec::new())));
        }

        self.flush(true)?;
        self.out.flush()?;
        Ok(self.out)
    }

    fn flush(&mut self, last: bool) -> Result<()> {
        let Some(pending) = self.pending.take() else {
            return Ok(());
        };
        let length;
        let (mut flags, plain): (u8, &[u8]) = match &pending {
            Pending::Data(chunk) => (0, chunk),
            Pending::Zeros(run) => {
                length = run.to_be_bytes();
                (ZEROS, &length)
            }
        };
        if last {
            flags |= LAST;
        }

        let sealed = self
            .key
            .seal(self.binding.context(self.index, flags)?, plain)?;
        self.out.write_all(&[flags])?;
        frame::write_prefixed(&mut self.out, &sealed, MAX_RECORD_BYTES)?;
        self.index += 1;
        Ok(())
    }
}

pub enum Record {
    Data(Value),
    Zeros(u64),
}

// Reads what a `SealedWriter` wrote, one record at a time.
pub struct SealedReader<'a, R> {
    input: R,
    key: &'a SealingKey,
    binding: Binding,
    index: u64,
    done: bool,
}

impl<'a, R: Read> SealedReader<'a, R> {
    pub fn new(input: R, key: &'a SealingKey, binding: Binding) -> Self {
        Self {
            input,
            key,
            binding,
            index: 0,
            done: false,
        }
    }

    // The next record, or `None` after the last one.
    pub fn next_record(&mut self) -> Result<Option<Record>> {
        if self.done {
            return Ok(None);
        }

        let mut flags = [0; 1];
        self.input.read_exact(&mut flags).map_err(truncated)?;
        let flags = flags[0];
        if flags & !(LAST | ZEROS) != 0 {
            return Err(Error::invalid("invalid sealed record"));
        }

        let sealed = frame::read_prefixed(&mut self.input, MAX_RECORD_BYTES).map_err(truncated)?;
        // no-slop-allow: no-discarded-error -- a failed open says only that authentication failed, which the message states
        let opened = self
            .key
            .open(self.binding.context(self.index, flags)?, &sealed)
            .map_err(|_| Error::invalid("a sealed record does not open; the file is damaged"))?;
        self.index += 1;
        self.done = flags & LAST != 0;
        if flags & ZEROS == 0 {
            return Ok(Some(Record::Data(opened)));
        }

        // no-slop-allow: no-discarded-error -- the slice error says only that the length differs, which the message states
        let length: [u8; 8] = opened
            .expose()
            .try_into()
            .map_err(|_| Error::invalid("invalid sealed record"))?;
        Ok(Some(Record::Zeros(u64::from_be_bytes(length))))
    }

    // The input after the last record, which must have been read.
    pub fn into_inner(self) -> R {
        self.input
    }
}

fn truncated(error: io::Error) -> Error {
    match error.kind() {
        io::ErrorKind::UnexpectedEof | io::ErrorKind::InvalidData => {
            Error::invalid("a sealed file is truncated or damaged")
        }
        _ => error.into(),
    }
}

// Seals `source` into `out`. Holes and chunks of zeros become zero runs, so a
// sparse memory file stays small.
pub fn seal_file(
    key: &SealingKey,
    binding: Binding,
    source: &File,
    out: &mut impl Write,
) -> Result<()> {
    out.write_all(MAGIC)?;
    let mut writer = SealedWriter::new(out, key, binding);
    let length = source.metadata()?.len();
    let chunk = len_u64(MAX_SECRET_BYTES);
    let mut buffer = Zeroizing::new(vec![0; MAX_SECRET_BYTES]);
    let mut offset = 0;
    while offset < length {
        let size = chunk.min(length - offset);
        if next_data(source, offset)?.is_none_or(|data| data >= offset + size) {
            writer.zeros(size)?;
            offset += size;
            continue;
        }

        let block = &mut buffer[..to_usize(size, "sealed chunk")?];
        source.read_exact_at(block, offset)?;
        if block.iter().all(|byte| *byte == 0) {
            writer.zeros(size)?;
        } else {
            writer.data(block)?;
        }

        offset += size;
    }

    writer.finish()?;
    Ok(())
}

// Where the next data at or after `offset` starts, or `None` when only a hole
// follows.
fn next_data(file: &File, offset: u64) -> Result<Option<u64>> {
    match seek(file, SeekFrom::Data(offset)) {
        Ok(data) => Ok(Some(data)),
        Err(Errno::NXIO) => Ok(None),
        // A filesystem without holes has data everywhere.
        Err(Errno::INVAL | Errno::OPNOTSUPP) => Ok(Some(offset)),
        Err(error) => Err(error.into()),
    }
}

// Opens what `seal_file` wrote into `target`, which must be empty, leaving
// holes for zero runs. Returns the opened length.
pub fn open_file(
    key: &SealingKey,
    binding: Binding,
    input: &mut impl Read,
    target: &File,
) -> Result<u64> {
    let mut magic = [0; 8];
    input.read_exact(&mut magic).map_err(truncated)?;
    if &magic != MAGIC {
        return Err(Error::invalid("not a sealed file"));
    }

    let mut reader = SealedReader::new(input, key, binding);
    let mut offset: u64 = 0;
    while let Some(record) = reader.next_record()? {
        let length = match record {
            Record::Data(chunk) => {
                target.write_all_at(chunk.expose(), offset)?;
                len_u64(chunk.expose().len())
            }
            Record::Zeros(length) => length,
        };
        offset = offset
            .checked_add(length)
            .ok_or_else(|| Error::invalid("a sealed file is too large"))?;
    }

    let mut rest = [0; 1];
    if reader.into_inner().read(&mut rest)? != 0 {
        return Err(Error::invalid(
            "a sealed file continues after its last record",
        ));
    }

    target.set_len(offset)?;
    Ok(offset)
}

// The most that sealing `length` bytes can take on disk.
pub fn sealed_bound(length: u64) -> u64 {
    let records = length.div_ceil(len_u64(MAX_SECRET_BYTES)).saturating_add(1);
    len_u64(MAGIC.len())
        .saturating_add(length)
        .saturating_add(records.saturating_mul(len_u64(RECORD_OVERHEAD)))
}
