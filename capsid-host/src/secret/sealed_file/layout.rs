use std::{fs::File, io, os::unix::fs::FileExt};

use aws_lc_rs::digest::{self, SHA256};
use capsid_core::{
    len_u64,
    units::{KIB, bytes_usize},
};
use capsid_protocol::ContentDigest;

use crate::{
    conversion::to_usize,
    error::{Error, Result},
    secret::{ENVELOPE_OVERHEAD, KEY_BYTES, NONCE_BYTES, TAG_BYTES},
};

// A sealed file is the magic, the plaintext length, the sealed root, the table
// with an entry for each piece, then each piece in a slot of its own, so one
// piece opens without reading the others. The root holds the key of the pieces
// and the digest of the table, so whoever opens it knows every piece.
const MAGIC: &[u8; 8] = b"CAPSIDP2";

pub const PIECE_BYTES: u64 = 64 * KIB;

pub const PREFIX_LEN: usize = MAGIC.len() + 8;

pub(crate) const DIGEST_BYTES: usize = 32;

pub(crate) const ROOT_BYTES: usize = KEY_BYTES + DIGEST_BYTES;

const SEALED_ROOT_BYTES: usize = ROOT_BYTES + ENVELOPE_OVERHEAD;

const LENGTH_BYTES: usize = 4;

// How much of a piece's SHA-256 its entry holds.
const PIECE_DIGEST_BYTES: usize = 16;

const ENTRY_BYTES: usize = LENGTH_BYTES + NONCE_BYTES + TAG_BYTES + PIECE_DIGEST_BYTES;

// Slots start at blocks of the filesystem, which it can share between files and
// give back.
pub(crate) const BLOCK_BYTES: u64 = 4 * KIB;

pub(crate) const BLOCK_LEN: usize = bytes_usize(BLOCK_BYTES);

pub type Block = [u8; BLOCK_LEN];

// What the table says of one piece. A piece of zeros has no bytes in its slot,
// and one as long as its plaintext isn't compressed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Entry {
    pub(crate) length: u32,

    pub(crate) nonce: [u8; NONCE_BYTES],

    pub(crate) tag: [u8; TAG_BYTES],

    pub(crate) digest: [u8; PIECE_DIGEST_BYTES],
}

impl Entry {
    pub(crate) fn holds_data(&self) -> bool {
        self.length != 0
    }

    fn write(&self, table: &mut Vec<u8>) {
        table.extend_from_slice(&self.length.to_be_bytes());
        table.extend_from_slice(&self.nonce);
        table.extend_from_slice(&self.tag);
        table.extend_from_slice(&self.digest);
    }

    fn read(bytes: &[u8; ENTRY_BYTES]) -> Self {
        let mut entry = Self::default();
        let mut length = [0; LENGTH_BYTES];
        let mut rest = bytes.as_slice();
        for field in [
            length.as_mut_slice(),
            &mut entry.nonce,
            &mut entry.tag,
            &mut entry.digest,
        ] {
            let (read, after) = rest.split_at(field.len());
            field.copy_from_slice(read);
            rest = after;
        }

        entry.length = u32::from_be_bytes(length);
        entry
    }
}

pub(crate) fn piece_digest(sealed: &[u8]) -> [u8; PIECE_DIGEST_BYTES] {
    let mut digest = [0; PIECE_DIGEST_BYTES];
    digest.copy_from_slice(&digest::digest(&SHA256, sealed).as_ref()[..PIECE_DIGEST_BYTES]);
    digest
}

// Where everything sits in the sealed file of `length` plaintext bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Layout {
    pub(crate) length: u64,
}

impl Layout {
    pub(crate) fn pieces(self) -> u64 {
        self.length.div_ceil(PIECE_BYTES)
    }

    pub(crate) fn header_end(self) -> u64 {
        len_u64(PREFIX_LEN + SEALED_ROOT_BYTES)
            .saturating_add(self.pieces().saturating_mul(len_u64(ENTRY_BYTES)))
    }

    pub(crate) fn piece_bytes(self, index: u64) -> u64 {
        PIECE_BYTES.min(self.length - index * PIECE_BYTES)
    }

    pub(crate) fn slot(self, index: u64) -> u64 {
        self.header_end()
            .div_ceil(BLOCK_BYTES)
            .saturating_mul(BLOCK_BYTES)
            .saturating_add(index.saturating_mul(PIECE_BYTES))
    }

    pub(crate) fn sealed_length(self) -> u64 {
        match self.pieces().checked_sub(1) {
            None => self.header_end(),
            Some(last) => self.slot(last).saturating_add(self.piece_bytes(last)),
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

// The length of the sealed file of `length` bytes. Its pieces are compressed and
// those of zeros are holes, so it may take much less on disk.
pub fn sealed_length(length: u64) -> u64 {
    Layout { length }.sealed_length()
}

// What a sealed file says of itself to whoever has no key: how its pieces are
// laid out, but nothing that proves it.
#[derive(Debug)]
pub(crate) struct Front {
    pub(crate) layout: Layout,

    pub(crate) root: Vec<u8>,

    pub(crate) entries: Vec<Entry>,
}

impl Front {
    pub(crate) fn read(file: &File) -> Result<Self> {
        let mut prefix = [0; PREFIX_LEN];
        file.read_exact_at(&mut prefix, 0).map_err(truncated)?;
        let layout = read_prefix(&prefix)?;
        if file.metadata()?.len() != layout.sealed_length() {
            return Err(Error::corrupt("a sealed file is truncated or damaged"));
        }

        let mut root = vec![0; to_usize(layout.header_end(), "sealed table")? - PREFIX_LEN];
        file.read_exact_at(&mut root, len_u64(PREFIX_LEN))
            .map_err(truncated)?;
        let table = root.split_off(SEALED_ROOT_BYTES);
        let (entries, _) = table.as_chunks::<ENTRY_BYTES>();
        let entries: Vec<Entry> = entries.iter().map(Entry::read).collect();
        if (0..)
            .zip(&entries)
            .any(|(index, entry)| u64::from(entry.length) > layout.piece_bytes(index))
        {
            return Err(Error::corrupt("a sealed file's table is damaged"));
        }

        Ok(Self {
            layout,
            root,
            entries,
        })
    }

    // Writes what comes before the pieces of `file`, and gives it its length.
    pub(crate) fn write(&self, file: &File) -> Result<()> {
        file.write_all_at(&self.bytes(), 0)?;
        Ok(file.set_len(self.layout.sealed_length())?)
    }

    // The digest of the sealed file. Since the table has the digest of each
    // piece, this one covers all of them.
    pub(crate) fn digest(&self) -> ContentDigest {
        ContentDigest::of(&self.bytes())
    }

    fn bytes(&self) -> Vec<u8> {
        let mut bytes = MAGIC.to_vec();
        bytes.extend_from_slice(&self.layout.length.to_be_bytes());
        bytes.extend_from_slice(&self.root);
        bytes.extend_from_slice(&table(&self.entries));
        bytes
    }
}

pub(crate) fn table(entries: &[Entry]) -> Vec<u8> {
    let mut table = Vec::with_capacity(entries.len() * ENTRY_BYTES);
    for entry in entries {
        entry.write(&mut table);
    }
    table
}

pub(crate) fn truncated(error: io::Error) -> Error {
    match error.kind() {
        io::ErrorKind::UnexpectedEof => {
            Error::corrupt("a sealed file is truncated or damaged").with_source(error)
        }
        _ => error.into(),
    }
}
