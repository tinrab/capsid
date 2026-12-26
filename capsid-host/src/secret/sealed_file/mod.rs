mod cipher;
mod layout;

use std::{
    fs::File,
    num::NonZeroUsize,
    os::unix::fs::{FileExt, MetadataExt},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread,
};

use aws_lc_rs::digest::{self, SHA256};
use capsid_core::{thread::JoinExt as _, units::bytes_usize};
use capsid_protocol::ContentDigest;
use rustix::{
    fs::{FallocateFlags, SeekFrom, fallocate, seek},
    io::Errno,
};
use uuid::Uuid;
use zeroize::Zeroizing;

pub use self::layout::{PIECE_BYTES, PREFIX_LEN, header_bytes, sealed_length};
use self::{
    cipher::{PieceKey, PieceSealer},
    layout::{Entry, Front, Layout, ROOT_BYTES, piece_digest, table, truncated},
};
use crate::{
    conversion::to_usize,
    error::{Error, Result},
    files::clone_file,
    secret::{Context, KEY_BYTES, SealingKey, Value},
};

// The most threads that seal one file, which never take more than half of the
// host's CPUs from its sandboxes.
const MAX_THREADS: usize = 4;

static ZEROS: [u8; bytes_usize(PIECE_BYTES)] = [0; bytes_usize(PIECE_BYTES)];

// File `file` of the artifact `artifact`, such as a checkpoint's memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileBinding {
    pub artifact: Uuid,

    pub file: u8,
}

// The opened header of a sealed file, which is enough to tell what of another
// file is the same.
pub struct SealedHeader {
    key: PieceKey,

    layout: Layout,

    entries: Vec<Entry>,
}

impl SealedHeader {
    pub fn open(key: &SealingKey, binding: FileBinding, file: &File) -> Result<Self> {
        let front = Front::read(file)?;
        let context = Context::file_root(binding.artifact, binding.file, front.layout.length)?;
        let root = key.open(context, &front.root).map_err(|error| {
            Error::corrupt("the root of a sealed file does not open").with_source(error)
        })?;
        let (secret, digest) = root
            .expose()
            .split_at_checked(KEY_BYTES)
            .ok_or_else(|| Error::corrupt("the root of a sealed file is damaged"))?;
        if digest::digest(&SHA256, &table(&front.entries)).as_ref() != digest {
            return Err(Error::corrupt("a sealed file's table is damaged"));
        }

        Ok(Self {
            key: PieceKey::from_secret(SealingKey::from_bytes(secret)?)?,
            layout: front.layout,
            entries: front.entries,
        })
    }

    fn write(&self, key: &SealingKey, binding: FileBinding, file: &File) -> Result<()> {
        let mut root = Zeroizing::new(Vec::with_capacity(ROOT_BYTES));
        root.extend_from_slice(self.key.secret().expose());
        root.extend_from_slice(digest::digest(&SHA256, &table(&self.entries)).as_ref());
        let context = Context::file_root(binding.artifact, binding.file, self.layout.length)?;
        Front {
            layout: self.layout,
            root: key.seal(context, &root)?,
            entries: self.entries.clone(),
        }
        .write(file)
    }
}

// An earlier sealed file of the same thing, such as the memory in a sandbox's
// last checkpoint.
#[derive(Clone, Copy)]
pub struct Earlier<'a> {
    pub header: &'a SealedHeader,

    pub file: &'a File,
}

// Seals `source` into `target`, which must be empty, and returns its header.
// What is as it was in `earlier` is a clone of that. It gives up once `target` is
// removed.
pub fn seal_file(
    key: &SealingKey,
    binding: FileBinding,
    source: &File,
    target: &File,
    earlier: Option<Earlier<'_>>,
) -> Result<SealedHeader> {
    let layout = Layout {
        length: source.metadata()?.len(),
    };
    let (piece_key, mut entries) = match earlier {
        Some(Earlier { header, file }) if header.layout == layout => {
            clone_file(file, target)?;
            let key = PieceKey::from_secret(header.key.secret().clone())?;
            (key, header.entries.clone())
        }
        _ => {
            let pieces = to_usize(layout.pieces(), "sealed pieces")?;
            (PieceKey::random()?, vec![Entry::default(); pieces])
        }
    };
    let sealing = Sealing {
        key: &piece_key,
        source,
        target,
        layout,
        earlier: &entries,
        next: AtomicU64::new(0),
    };
    let changed = thread::scope(|scope| {
        let threads: Vec<_> = (0..threads())
            .map(|_| scope.spawn(|| sealing.run()))
            .collect();
        threads
            .into_iter()
            .map(|thread| thread.join_named("a thread that seals a file")?)
            .collect::<Result<Vec<_>>>()
    })?;
    for (index, entry) in changed.into_iter().flatten() {
        entries[index] = entry;
    }

    let header = SealedHeader {
        key: piece_key,
        layout,
        entries,
    };
    header.write(key, binding, target)?;
    Ok(header)
}

fn threads() -> usize {
    let processors = thread::available_parallelism().map_or(1, NonZeroUsize::get);
    (processors / 2).clamp(1, MAX_THREADS)
}

// The pieces of a file on their way into their slots, which several threads
// take one after the other.
struct Sealing<'a> {
    key: &'a PieceKey,

    source: &'a File,

    target: &'a File,

    layout: Layout,

    // What the slots of `target` hold.
    earlier: &'a [Entry],

    next: AtomicU64,
}

impl Sealing<'_> {
    // Seals pieces until none is left, and returns the entries that changed.
    fn run(&self) -> Result<Vec<(usize, Entry)>> {
        let mut sealer = PieceSealer::create(self.key)?;
        let mut plain = Zeroizing::new(vec![0; to_usize(PIECE_BYTES, "sealed piece")?]);
        let mut changed = Vec::new();
        loop {
            let index = self.next.fetch_add(1, Ordering::Relaxed);
            if index >= self.layout.pieces() {
                return Ok(changed);
            }

            match self.piece(index, &mut sealer, &mut plain) {
                Ok(None) => {}
                Ok(Some(entry)) => changed.push((to_usize(index, "sealed piece")?, entry)),
                Err(error) => {
                    // The other threads need not go on.
                    self.next.store(self.layout.pieces(), Ordering::Relaxed);
                    return Err(error);
                }
            }
        }
    }

    fn piece(
        &self,
        index: u64,
        sealer: &mut PieceSealer<'_>,
        plain: &mut [u8],
    ) -> Result<Option<Entry>> {
        let earlier = &self.earlier[to_usize(index, "sealed piece")?];
        let plain = self.read(index, plain)?;
        let nonce = plain.map(|plain| self.key.nonce(index, plain));
        if nonce == earlier.holds_data().then_some(earlier.nonce) {
            return Ok(None);
        }

        if self.target.metadata()?.nlink() == 0 {
            return Err(Error::conflict(
                "the file was removed while it was being sealed",
            ));
        }

        let slot = self.layout.slot(index);
        if earlier.holds_data() {
            fallocate(
                self.target,
                FallocateFlags::PUNCH_HOLE | FallocateFlags::KEEP_SIZE,
                slot,
                PIECE_BYTES,
            )?;
        }

        let Some((plain, nonce)) = plain.zip(nonce) else {
            return Ok(Some(Entry::default()));
        };
        let (entry, sealed) = sealer.seal(index, nonce, plain)?;
        self.target.write_all_at(sealed, slot)?;
        Ok(Some(entry))
    }

    // The plaintext of piece `index`, or `None` if it's all zeros.
    fn read<'b>(&self, index: u64, buffer: &'b mut [u8]) -> Result<Option<&'b [u8]>> {
        let offset = index * PIECE_BYTES;
        let size = self.layout.piece_bytes(index);
        if next_data(self.source, offset)?.is_none_or(|data| data >= offset + size) {
            return Ok(None);
        }

        let piece = &mut buffer[..to_usize(size, "sealed piece")?];
        self.source.read_exact_at(piece, offset)?;
        Ok((*piece != ZEROS[..piece.len()]).then_some(piece))
    }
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

    header: Arc<SealedHeader>,
}

impl SealedFile {
    pub fn open(key: &SealingKey, binding: FileBinding, file: File) -> Result<Self> {
        Ok(Self {
            header: Arc::new(SealedHeader::open(key, binding, &file)?),
            file,
        })
    }

    pub fn header(&self) -> &Arc<SealedHeader> {
        &self.header
    }

    pub fn length(&self) -> u64 {
        self.header.layout.length
    }

    pub fn pieces(&self) -> u64 {
        self.header.layout.pieces()
    }

    // Where the bytes of piece `index` sit in the sealed file, as an offset and a
    // length, or `None` for a piece of zeros.
    pub fn piece_span(&self, index: u64) -> Option<(u64, u64)> {
        let entry = self.entry(index).filter(|entry| entry.holds_data())?;
        Some((self.header.layout.slot(index), u64::from(entry.length)))
    }

    // The plaintext of piece `index`, or `None` for a piece of zeros.
    pub fn piece(&self, index: u64) -> Result<Option<Value>> {
        let entry = self
            .entry(index)
            .ok_or_else(|| Error::invalid("a sealed file has no such piece"))?;
        if !entry.holds_data() {
            return Ok(None);
        }

        let layout = self.header.layout;
        let sealed = read_slot(&self.file, layout, index, entry)?;
        let plain = self
            .header
            .key
            .open(index, entry, &sealed, layout.piece_bytes(index))?;
        Ok(Some(Value::new(plain)))
    }

    fn entry(&self, index: u64) -> Option<&Entry> {
        self.header.entries.get(usize::try_from(index).ok()?)
    }
}

fn read_slot(file: &File, layout: Layout, index: u64, entry: &Entry) -> Result<Vec<u8>> {
    let mut sealed = vec![0; to_usize(entry.length, "sealed piece")?];
    file.read_exact_at(&mut sealed, layout.slot(index))
        .map_err(truncated)?;
    Ok(sealed)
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

// The digest of a sealed file, which `verify_sealed` checks without its key.
pub fn sealed_digest(file: &File) -> Result<ContentDigest> {
    Ok(Front::read(file)?.digest())
}

// Whether each byte that `file` holds is what its digest stands for.
pub fn verify_sealed(file: &File, digest: &ContentDigest) -> Result<bool> {
    let front = Front::read(file)?;
    if front.digest() != *digest {
        return Ok(false);
    }

    for (index, entry) in (0..).zip(&front.entries) {
        if entry.holds_data()
            && piece_digest(&read_slot(file, front.layout, index, entry)?) != entry.digest
        {
            return Ok(false);
        }
    }
    Ok(true)
}
