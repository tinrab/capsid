use std::{fs::File, io, os::unix::fs::FileExt};

use capsid_core::len_u64;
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

// A sealed file is the magic, the plaintext length, the sealed map of which
// pieces hold data, then each piece's envelope in a slot of its own, so one
// piece opens without reading the others. Pieces of zeros leave their slots
// as holes.
const MAGIC: &[u8; 8] = b"CAPSIDP1";

pub const PIECE_BYTES: u64 = MAX_SECRET_BYTES as u64;

pub const PREFIX_LEN: usize = MAGIC.len() + 8;

const PREFIX_BYTES: u64 = PREFIX_LEN as u64;

const OVERHEAD: u64 = ENVELOPE_OVERHEAD as u64;

const SLOT_BYTES: u64 = PIECE_BYTES + OVERHEAD;

// File `file` of the artifact `artifact`, such as a checkpoint's memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileBinding {
    pub artifact: Uuid,
    pub file: u8,
}

impl FileBinding {
    fn header(self, index: u64, length: u64) -> Result<Context> {
        Context::file_header(self.artifact, self.file, index, length)
    }

    fn piece(self, index: u64, length: u64) -> Result<Context> {
        Context::file_piece(self.artifact, self.file, index, length)
    }
}

// Where everything sits in the sealed file of `length` plaintext bytes.
#[derive(Debug, Clone, Copy)]
struct Layout {
    length: u64,
}

impl Layout {
    fn pieces(self) -> u64 {
        self.length.div_ceil(PIECE_BYTES)
    }

    fn map_bytes(self) -> u64 {
        self.pieces().div_ceil(8)
    }

    // The map is sealed in envelopes of at most one piece each, and an empty
    // one still seals the length.
    fn header_envelopes(self) -> u64 {
        self.map_bytes().div_ceil(PIECE_BYTES).max(1)
    }

    fn header_end(self) -> u64 {
        PREFIX_BYTES
            .saturating_add(self.map_bytes())
            .saturating_add(self.header_envelopes().saturating_mul(OVERHEAD))
    }

    fn piece_bytes(self, index: u64) -> u64 {
        PIECE_BYTES.min(self.length - index * PIECE_BYTES)
    }

    fn slot(self, index: u64) -> u64 {
        self.header_end()
            .saturating_add(index.saturating_mul(SLOT_BYTES))
    }

    fn sealed_length(self) -> u64 {
        match self.pieces().checked_sub(1) {
            None => self.header_end(),
            Some(last) => self
                .slot(last)
                .saturating_add(self.piece_bytes(last))
                .saturating_add(OVERHEAD),
        }
    }
}

// How many bytes of a sealed file come before its first piece, from the
// first `PREFIX_LEN` bytes of the file: what must be there to open it.
pub fn header_bytes(prefix: &[u8]) -> Result<u64> {
    let (magic, rest) = prefix
        .split_first_chunk::<8>()
        .ok_or_else(|| Error::invalid("a sealed file is truncated or damaged"))?;
    let length = rest
        .first_chunk::<8>()
        .ok_or_else(|| Error::invalid("a sealed file is truncated or damaged"))?;
    if magic != MAGIC {
        return Err(Error::invalid("not a sealed file"));
    }

    Ok(Layout {
        length: u64::from_be_bytes(*length),
    }
    .header_end())
}

// The length of the sealed file of `length` bytes. Its pieces of zeros are
// holes, so it may take much less on disk.
pub fn sealed_length(length: u64) -> u64 {
    Layout { length }.sealed_length()
}

// Seals `source` into `target`, which must be empty.
pub fn seal_file(
    key: &SealingKey,
    binding: FileBinding,
    source: &File,
    target: &File,
) -> Result<()> {
    let layout = Layout {
        length: source.metadata()?.len(),
    };
    let mut map = vec![0; to_usize(layout.map_bytes(), "sealed map")?];
    let mut buffer = Zeroizing::new(vec![0; MAX_SECRET_BYTES]);
    for index in 0..layout.pieces() {
        let offset = index * PIECE_BYTES;
        let size = layout.piece_bytes(index);
        if next_data(source, offset)?.is_none_or(|data| data >= offset + size) {
            continue;
        }

        let piece = &mut buffer[..to_usize(size, "sealed piece")?];
        source.read_exact_at(piece, offset)?;
        if piece.iter().all(|byte| *byte == 0) {
            continue;
        }

        map[to_usize(index / 8, "sealed map")?] |= 1 << (index % 8);
        let sealed = key.seal(binding.piece(index, layout.length)?, piece)?;
        target.write_all_at(&sealed, layout.slot(index))?;
    }

    target.write_all_at(MAGIC, 0)?;
    target.write_all_at(&layout.length.to_be_bytes(), len_u64(MAGIC.len()))?;
    let mut position = PREFIX_BYTES;
    for index in 0..layout.header_envelopes() {
        let sealed = key.seal(
            binding.header(index, layout.length)?,
            map_part(&map, index)?,
        )?;
        target.write_all_at(&sealed, position)?;
        position += len_u64(sealed.len());
    }

    target.set_len(layout.sealed_length())?;
    Ok(())
}

fn map_part(map: &[u8], index: u64) -> Result<&[u8]> {
    let start = to_usize(index * PIECE_BYTES, "sealed map")?.min(map.len());
    let end = start.saturating_add(MAX_SECRET_BYTES).min(map.len());
    Ok(&map[start..end])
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

// A sealed file whose header has been opened, from which pieces open one at
// a time.
pub struct SealedFile {
    file: File,
    key: SealingKey,
    binding: FileBinding,
    layout: Layout,
    map: Vec<u8>,
}

impl SealedFile {
    pub fn open(key: &SealingKey, binding: FileBinding, file: File) -> Result<Self> {
        let mut prefix = [0; PREFIX_LEN];
        file.read_exact_at(&mut prefix, 0).map_err(truncated)?;
        let (magic, length) = prefix.split_at(MAGIC.len());
        if magic != MAGIC {
            return Err(Error::invalid("not a sealed file"));
        }

        let mut length_bytes = [0; 8];
        length_bytes.copy_from_slice(length);
        let layout = Layout {
            length: u64::from_be_bytes(length_bytes),
        };
        if file.metadata()?.len() != layout.sealed_length() {
            return Err(Error::invalid("a sealed file is truncated or damaged"));
        }

        let map_bytes = to_usize(layout.map_bytes(), "sealed map")?;
        let mut map = Vec::with_capacity(map_bytes);
        let mut position = PREFIX_BYTES;
        for index in 0..layout.header_envelopes() {
            let part = PIECE_BYTES.min(len_u64(map_bytes) - len_u64(map.len()));
            let opened = read_envelope(
                &file,
                key,
                binding.header(index, layout.length)?,
                position,
                part,
            )?;
            map.extend_from_slice(opened.expose());
            position += part + OVERHEAD;
        }

        let used = layout.pieces() % 8;
        if used != 0 && map.last().is_some_and(|byte| byte >> used != 0) {
            return Err(Error::invalid("a sealed file's map is damaged"));
        }

        Ok(Self {
            file,
            key: key.clone(),
            binding,
            layout,
            map,
        })
    }

    pub fn length(&self) -> u64 {
        self.layout.length
    }

    pub fn pieces(&self) -> u64 {
        self.layout.pieces()
    }

    // Where piece `index` sits in the sealed file, as an offset and a length.
    pub fn piece_span(&self, index: u64) -> (u64, u64) {
        (
            self.layout.slot(index),
            self.layout.piece_bytes(index) + OVERHEAD,
        )
    }

    pub fn holds_data(&self, index: u64) -> bool {
        usize::try_from(index / 8)
            .ok()
            .and_then(|byte| self.map.get(byte))
            .is_some_and(|byte| byte & (1 << (index % 8)) != 0)
    }

    // The plaintext of piece `index`, or `None` for a piece of zeros.
    pub fn piece(&self, index: u64) -> Result<Option<Value>> {
        if index >= self.pieces() {
            return Err(Error::invalid("a sealed file has no such piece"));
        }

        if !self.holds_data(index) {
            return Ok(None);
        }

        read_envelope(
            &self.file,
            &self.key,
            self.binding.piece(index, self.layout.length)?,
            self.layout.slot(index),
            self.layout.piece_bytes(index),
        )
        .map(Some)
    }

    // Writes the plaintext into `target`, which must be empty, leaving holes
    // for pieces of zeros.
    pub fn open_into(&self, target: &File) -> Result<()> {
        for index in 0..self.pieces() {
            if let Some(piece) = self.piece(index)? {
                target.write_all_at(piece.expose(), index * PIECE_BYTES)?;
            }
        }

        target.set_len(self.layout.length)?;
        Ok(())
    }
}

fn read_envelope(
    file: &File,
    key: &SealingKey,
    context: Context,
    position: u64,
    plaintext: u64,
) -> Result<Value> {
    let mut envelope = vec![0; to_usize(plaintext + OVERHEAD, "sealed envelope")?];
    file.read_exact_at(&mut envelope, position)
        .map_err(truncated)?;
    // no-slop-allow: no-discarded-error -- a failed open says only that authentication failed, which the message states
    key.open(context, &envelope)
        .map_err(|_| Error::invalid("a sealed piece does not open; the file is damaged"))
}

fn truncated(error: io::Error) -> Error {
    match error.kind() {
        io::ErrorKind::UnexpectedEof => Error::invalid("a sealed file is truncated or damaged"),
        _ => error.into(),
    }
}

// Opens the sealed file `source` into `target`, which must be empty, and
// returns the plaintext length.
pub fn open_file(
    key: &SealingKey,
    binding: FileBinding,
    source: File,
    target: &File,
) -> Result<u64> {
    let sealed = SealedFile::open(key, binding, source)?;
    sealed.open_into(target)?;
    Ok(sealed.length())
}
