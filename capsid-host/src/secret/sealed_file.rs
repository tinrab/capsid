use std::{
    fs::File,
    io,
    num::NonZeroUsize,
    os::unix::fs::{FileExt, MetadataExt},
    sync::atomic::{AtomicU8, AtomicU64, Ordering},
    thread,
};

use capsid_core::{len_u64, thread::JoinExt as _};
use rustix::{
    fs::{SeekFrom, seek},
    io::Errno,
};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    conversion::to_usize,
    error::{Error, Result},
    secret::{Context, ENVELOPE_OVERHEAD, MAX_SECRET_BYTES, PreparedKey, SealingKey, Value},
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

static ZEROS: [u8; MAX_SECRET_BYTES] = [0; MAX_SECRET_BYTES];

// The most threads that seal one file, which never take more than half of the
// host's CPUs from its sandboxes.
const MAX_THREADS: usize = 4;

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

// The layout of a sealed file from its first `PREFIX_LEN` bytes.
fn read_prefix(prefix: &[u8]) -> Result<Layout> {
    let (magic, rest) = prefix
        .split_first_chunk::<8>()
        .ok_or_else(|| Error::corrupt("a sealed file is truncated or damaged"))?;
    let length = rest
        .first_chunk::<8>()
        .ok_or_else(|| Error::corrupt("a sealed file is truncated or damaged"))?;
    if magic != MAGIC {
        return Err(Error::corrupt("a file is not a sealed file"));
    }

    Ok(Layout {
        length: u64::from_be_bytes(*length),
    })
}

// How many bytes of a sealed file come before its first piece, from the
// first `PREFIX_LEN` bytes of the file: what must be there to open it.
pub fn header_bytes(prefix: &[u8]) -> Result<u64> {
    Ok(read_prefix(prefix)?.header_end())
}

// The length of the sealed file of `length` bytes. Its pieces of zeros are
// holes, so it may take much less on disk.
pub fn sealed_length(length: u64) -> u64 {
    Layout { length }.sealed_length()
}

// Seals `source` into `target`, which must be empty. It gives up once `target`
// is removed.
pub fn seal_file(
    key: &SealingKey,
    binding: FileBinding,
    source: &File,
    target: &File,
) -> Result<()> {
    let layout = Layout {
        length: source.metadata()?.len(),
    };
    let sealing = Sealing {
        key: key.prepare()?,
        binding,
        source,
        target,
        layout,
        next: AtomicU64::new(0),
        map: (0..to_usize(layout.map_bytes(), "sealed map")?)
            .map(|_| AtomicU8::new(0))
            .collect(),
    };
    thread::scope(|scope| {
        let threads: Vec<_> = (0..threads())
            .map(|_| scope.spawn(|| sealing.run()))
            .collect();
        threads
            .into_iter()
            .try_for_each(|thread| thread.join_named("a thread that seals a file")?)
    })?;
    let map: Vec<u8> = sealing.map.into_iter().map(AtomicU8::into_inner).collect();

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

fn threads() -> usize {
    let processors = thread::available_parallelism().map_or(1, NonZeroUsize::get);
    (processors / 2).clamp(1, MAX_THREADS)
}

// The pieces of a file on their way into their slots, which several threads
// take one after the other.
struct Sealing<'a> {
    key: PreparedKey,

    binding: FileBinding,

    source: &'a File,

    target: &'a File,

    layout: Layout,

    next: AtomicU64,

    map: Vec<AtomicU8>,
}

impl Sealing<'_> {
    fn run(&self) -> Result<()> {
        let mut plain = Zeroizing::new(vec![0; MAX_SECRET_BYTES]);
        let mut sealed = Vec::new();
        loop {
            let index = self.next.fetch_add(1, Ordering::Relaxed);
            if index >= self.layout.pieces() {
                return Ok(());
            }

            if let Err(error) = self.piece(index, &mut plain, &mut sealed) {
                // The other threads need not go on.
                self.next.store(self.layout.pieces(), Ordering::Relaxed);
                return Err(error);
            }
        }
    }

    fn piece(&self, index: u64, plain: &mut [u8], sealed: &mut Vec<u8>) -> Result<()> {
        let offset = index * PIECE_BYTES;
        let size = self.layout.piece_bytes(index);
        if next_data(self.source, offset)?.is_none_or(|data| data >= offset + size) {
            return Ok(());
        }

        let piece = &mut plain[..to_usize(size, "sealed piece")?];
        self.source.read_exact_at(piece, offset)?;
        if *piece == ZEROS[..piece.len()] {
            return Ok(());
        }

        if self.target.metadata()?.nlink() == 0 {
            return Err(Error::conflict(
                "the file was removed while it was being sealed",
            ));
        }

        let context = self.binding.piece(index, self.layout.length)?;
        self.key.seal_into(context, piece, sealed)?;
        self.target.write_all_at(sealed, self.layout.slot(index))?;
        self.map[to_usize(index / 8, "sealed map")?].fetch_or(1 << (index % 8), Ordering::Relaxed);
        Ok(())
    }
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

    key: PreparedKey,

    binding: FileBinding,

    layout: Layout,

    map: Vec<u8>,
}

impl SealedFile {
    pub fn open(key: &SealingKey, binding: FileBinding, file: File) -> Result<Self> {
        let key = key.prepare()?;
        let mut prefix = [0; PREFIX_LEN];
        file.read_exact_at(&mut prefix, 0).map_err(truncated)?;
        let layout = read_prefix(&prefix)?;
        if file.metadata()?.len() != layout.sealed_length() {
            return Err(Error::corrupt("a sealed file is truncated or damaged"));
        }

        let map_bytes = to_usize(layout.map_bytes(), "sealed map")?;
        let mut map = Vec::with_capacity(map_bytes);
        let mut position = PREFIX_BYTES;
        for index in 0..layout.header_envelopes() {
            let part = PIECE_BYTES.min(len_u64(map_bytes) - len_u64(map.len()));
            let opened = read_envelope(
                &file,
                &key,
                binding.header(index, layout.length)?,
                position,
                part,
            )?;
            map.extend_from_slice(opened.expose());
            position += part + OVERHEAD;
        }

        let used = layout.pieces() % 8;
        if used != 0 && map.last().is_some_and(|byte| byte >> used != 0) {
            return Err(Error::corrupt("a sealed file's map is damaged"));
        }

        Ok(Self {
            file,
            key,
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
}

fn read_envelope(
    file: &File,
    key: &PreparedKey,
    context: Context,
    position: u64,
    plaintext: u64,
) -> Result<Value> {
    let mut envelope = vec![0; to_usize(plaintext + OVERHEAD, "sealed envelope")?];
    file.read_exact_at(&mut envelope, position)
        .map_err(truncated)?;
    key.open(context, &envelope).map_err(|error| {
        Error::corrupt("a piece of a sealed file does not open").with_source(error)
    })
}

fn truncated(error: io::Error) -> Error {
    match error.kind() {
        io::ErrorKind::UnexpectedEof => {
            Error::corrupt("a sealed file is truncated or damaged").with_source(error)
        }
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
    // Pieces of zeros stay holes.
    for index in 0..sealed.pieces() {
        if let Some(piece) = sealed.piece(index)? {
            target.write_all_at(piece.expose(), index * PIECE_BYTES)?;
        }
    }

    target.set_len(sealed.length())?;
    Ok(sealed.length())
}
