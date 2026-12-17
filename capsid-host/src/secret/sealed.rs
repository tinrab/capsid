use std::io::{self, Read, Write};

use capsid_core::frame;
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    error::{Error, Result},
    secret::{Context, ENVELOPE_OVERHEAD, MAX_SECRET_BYTES, SealingKey, Value},
};

// A sealed record's envelope: up to one chunk and what seals it.
const MAX_RECORD_BYTES: usize = MAX_SECRET_BYTES + ENVELOPE_OVERHEAD;

const LAST: u8 = 1;

// The controller snapshot a sealed stream belongs to, so a record opens only
// at its place in the stream it was written for.
#[derive(Debug, Clone, Copy)]
pub struct StreamBinding {
    pub authority: Uuid,
    pub snapshot: Uuid,
}

impl StreamBinding {
    fn context(self, index: u64, flags: u8) -> Result<Context> {
        Context::snapshot_chunk(self.authority, self.snapshot, index, flags & LAST != 0)
    }
}

// Writes a stream of records, each a chunk of at most 64 KiB sealed with its
// index and whether it is the last one, so records can't be moved between
// streams, reordered, or cut off. One chunk is held back until the next
// shows whether it is the last.
pub struct SealedWriter<'a, W> {
    out: W,
    key: &'a SealingKey,
    binding: StreamBinding,
    index: u64,
    pending: Option<Zeroizing<Vec<u8>>>,
}

impl<'a, W: Write> SealedWriter<'a, W> {
    pub fn new(out: W, key: &'a SealingKey, binding: StreamBinding) -> Self {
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
        self.pending = Some(Zeroizing::new(chunk.to_vec()));
        Ok(())
    }

    pub fn finish(mut self) -> Result<W> {
        if self.pending.is_none() {
            self.pending = Some(Zeroizing::new(Vec::new()));
        }

        self.flush(true)?;
        self.out.flush()?;
        Ok(self.out)
    }

    fn flush(&mut self, last: bool) -> Result<()> {
        let Some(chunk) = self.pending.take() else {
            return Ok(());
        };
        let flags = if last { LAST } else { 0 };
        let sealed = self
            .key
            .seal(self.binding.context(self.index, flags)?, &chunk)?;
        self.out.write_all(&[flags])?;
        frame::write_prefixed(&mut self.out, &sealed, MAX_RECORD_BYTES)?;
        self.index += 1;
        Ok(())
    }
}

// Reads what a `SealedWriter` wrote, one chunk at a time.
pub struct SealedReader<'a, R> {
    input: R,
    key: &'a SealingKey,
    binding: StreamBinding,
    index: u64,
    done: bool,
}

impl<'a, R: Read> SealedReader<'a, R> {
    pub fn new(input: R, key: &'a SealingKey, binding: StreamBinding) -> Self {
        Self {
            input,
            key,
            binding,
            index: 0,
            done: false,
        }
    }

    // The next chunk, or `None` after the last one.
    pub fn next_chunk(&mut self) -> Result<Option<Value>> {
        if self.done {
            return Ok(None);
        }

        let mut flags = [0; 1];
        self.input.read_exact(&mut flags).map_err(truncated)?;
        let flags = flags[0];
        if flags & !LAST != 0 {
            return Err(Error::invalid("invalid sealed record"));
        }

        let sealed = frame::read_prefixed(&mut self.input, MAX_RECORD_BYTES).map_err(truncated)?;
        // no-slop-allow: no-discarded-error -- a failed open says only that authentication failed, which the message states
        let opened = self
            .key
            .open(self.binding.context(self.index, flags)?, &sealed)
            .map_err(|_| Error::invalid("a sealed record does not open; the stream is damaged"))?;
        self.index += 1;
        self.done = flags & LAST != 0;
        Ok(Some(opened))
    }
}

fn truncated(error: io::Error) -> Error {
    match error.kind() {
        io::ErrorKind::UnexpectedEof | io::ErrorKind::InvalidData => {
            Error::invalid("a sealed stream is truncated or damaged")
        }
        _ => error.into(),
    }
}
