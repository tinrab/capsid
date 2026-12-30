use std::{
    collections::BTreeMap,
    fs::File,
    io::{self, BufWriter, Read, Seek, SeekFrom, Write},
    iter,
};

use capsid_core::{
    len_u64,
    units::{KIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_model::dataset::{Entry, Manifest};
use capsid_protocol::ContentDigest;

use crate::conversion::{to_u16, to_u32};

const BLOCK_BITS: u8 = 12;

const BLOCK_BYTES: u64 = 4 * KIB;

const SUPERBLOCK_START: usize = bytes_usize(KIB);

const SUPERBLOCK_BYTES: usize = 128;

const MAGIC: u32 = 0xe0f5_e1e2;

const INODE_BYTES: usize = 64;

// The number of an inode is its place on the disk in units of this.
const INODE_UNIT_BYTES: usize = 32;

const NAME_ENTRY_BYTES: usize = 12;

// An inode of 64 bytes whose content is in whole blocks, one after another.
const PLAIN_INODE: u16 = 1;

const DIRECTORY_MODE: u16 = 0o040_755;

const LINK_MODE: u16 = 0o120_777;

const FILE_MODE: u16 = 0o100_644;

const EXECUTABLE_MODE: u16 = 0o100_755;

// 2000-01-01: a version keeps no times, and a zip archive, such as a Python
// wheel, takes no file from before 1980.
const FILE_TIME: u64 = 946_684_800;

// What a directory says of each name in it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    File,
    Directory,
    Link,
}

impl Kind {
    fn code(self) -> u8 {
        match self {
            Self::File => 1,
            Self::Directory => 2,
            Self::Link => 7,
        }
    }
}

// The names in a directory with their inodes. The kernel searches them by
// halves, so they are in the order of their bytes.
type Names<'a> = BTreeMap<&'a [u8], (usize, Kind)>;

// A directory's names before any entry is in it.
fn own_names<'a>(index: usize, parent: usize) -> Names<'a> {
    let own: [(&[u8], usize); 2] = [(b".", index), (b"..", parent)];
    own.into_iter()
        .map(|(name, index)| (name, (index, Kind::Directory)))
        .collect()
}

struct Inode {
    mode: u16,

    links: usize,

    bytes: u64,

    block: u64,
}

impl Inode {
    fn encode(&self, index: usize) -> Result<Vec<u8>> {
        let mut encoded = Vec::with_capacity(INODE_BYTES);
        encoded.extend(PLAIN_INODE.to_le_bytes());
        // No extended attributes.
        encoded.extend(0_u16.to_le_bytes());
        encoded.extend(self.mode.to_le_bytes());
        encoded.extend(0_u16.to_le_bytes());
        encoded.extend(self.bytes.to_le_bytes());
        encoded.extend(to_u32(self.block, "block of a dataset's disk")?.to_le_bytes());
        encoded.extend(to_u32(index, "inode of a dataset's disk")?.to_le_bytes());
        // Root's user and group.
        encoded.extend(0_u64.to_le_bytes());
        encoded.extend(FILE_TIME.to_le_bytes());
        encoded.extend(0_u32.to_le_bytes());
        encoded.extend(to_u32(self.links, "links to a directory of a dataset")?.to_le_bytes());
        encoded.resize(INODE_BYTES, 0);
        Ok(encoded)
    }
}

// Where the inode with this index is on the disk.
fn place(index: usize) -> usize {
    SUPERBLOCK_START + SUPERBLOCK_BYTES + index * INODE_BYTES
}

fn number(index: usize) -> usize {
    place(index) / INODE_UNIT_BYTES
}

// Writes the files of a version as an EROFS filesystem without compression, as
// fs/erofs/erofs_fs.h of Linux 6.1 describes it: a superblock, the inodes, and
// the content of each in blocks. Root owns everything, and the same version
// always makes the same bytes. Files with the same content share its blocks,
// but each has an inode of its own, so they aren't links to one file.
pub(crate) fn write(
    disk: &File,
    manifest: &Manifest,
    open: impl Fn(&ContentDigest) -> Result<File>,
) -> Result<()> {
    let directories = directories(manifest)?;
    let count = manifest.entries.len() + 1;
    let mut content = Content {
        disk,
        blocks: len_u64(place(count)).div_ceil(BLOCK_BYTES),
    };
    let mut inodes = Vec::with_capacity(count);
    let mut stored = BTreeMap::new();
    let entries = manifest
        .entries
        .iter()
        .map(|(path, entry)| (path.as_str(), entry));
    for (path, entry) in iter::once(("", &Entry::Directory)).chain(entries) {
        inodes.push(match entry {
            Entry::Directory => {
                let names = &directories[path];
                let listing = listing(names)?;
                let bytes = len_u64(listing.len());
                Inode {
                    mode: DIRECTORY_MODE,
                    // One of them is `.`, and another counts the name that
                    // the directory has in its parent.
                    links: names
                        .values()
                        .filter(|(_, kind)| *kind == Kind::Directory)
                        .count(),
                    bytes,
                    block: content.append(listing.as_slice(), bytes)?,
                }
            }
            Entry::Link { target } => {
                let bytes = len_u64(target.len());
                Inode {
                    mode: LINK_MODE,
                    links: 1,
                    bytes,
                    block: content.append(target.as_bytes(), bytes)?,
                }
            }
            Entry::File {
                digest,
                bytes,
                executable,
            } => {
                let block = match stored.get(digest) {
                    Some(block) => *block,
                    None => content.append(open(digest)?, *bytes)?,
                };
                stored.insert(digest, block);
                Inode {
                    mode: if *executable {
                        EXECUTABLE_MODE
                    } else {
                        FILE_MODE
                    },
                    links: 1,
                    bytes: *bytes,
                    block,
                }
            }
        });
    }

    let blocks = content.blocks;
    disk.set_len(blocks * BLOCK_BYTES)?;
    let mut start = BufWriter::new(disk);
    start.seek(SeekFrom::Start(len_u64(SUPERBLOCK_START)))?;
    start.write_all(&superblock(count, blocks)?)?;
    for (index, inode) in inodes.iter().enumerate() {
        start.write_all(&inode.encode(index)?)?;
    }

    start.flush()?;
    Ok(())
}

// The directories of the version by their paths, with the root as "". The root
// has the first inode, and the entries have the next ones in their order.
fn directories(manifest: &Manifest) -> Result<BTreeMap<&str, Names<'_>>> {
    let mut directories = BTreeMap::from([("", own_names(0, 0))]);
    for ((path, entry), index) in manifest.entries.iter().zip(1..) {
        let (parent, name) = path.rsplit_once('/').unwrap_or(("", path));
        let siblings = directories
            .get_mut(parent)
            .ok_or_else(|| Error::invalid(format!("{path} is in no listed directory")))?;
        let kind = match entry {
            Entry::Directory => Kind::Directory,
            Entry::Link { .. } => Kind::Link,
            Entry::File { .. } => Kind::File,
        };
        siblings.insert(name.as_bytes(), (index, kind));
        if kind == Kind::Directory {
            let (above, _) = siblings[b".".as_slice()];
            directories.insert(path, own_names(index, above));
        }
    }
    Ok(directories)
}

// The content of a directory. Each block begins with entries of a fixed size,
// and the names of those entries follow.
fn listing(names: &Names<'_>) -> Result<Vec<u8>> {
    let mut listing = Vec::new();
    let mut names = names.iter().peekable();
    while names.peek().is_some() {
        let mut room = bytes_usize(BLOCK_BYTES);
        let mut block = Vec::new();
        while let Some(entry) = names.next_if(|(name, _)| NAME_ENTRY_BYTES + name.len() <= room) {
            room -= NAME_ENTRY_BYTES + entry.0.len();
            block.push(entry);
        }

        let mut name_at = block.len() * NAME_ENTRY_BYTES;
        for (name, (index, kind)) in &block {
            listing.extend(len_u64(number(*index)).to_le_bytes());
            listing.extend(to_u16(name_at, "place of a name in a directory")?.to_le_bytes());
            listing.extend([kind.code(), 0]);
            name_at += name.len();
        }

        for (name, _) in block {
            listing.extend(*name);
        }

        listing.resize(listing.len() + room, 0);
    }
    Ok(listing)
}

fn superblock(inodes: usize, blocks: u64) -> Result<Vec<u8>> {
    let mut encoded = Vec::with_capacity(SUPERBLOCK_BYTES);
    encoded.extend(MAGIC.to_le_bytes());
    // The checksum, and the feature that says there is one.
    encoded.extend(0_u64.to_le_bytes());
    encoded.extend([BLOCK_BITS, 0]);
    encoded.extend(to_u16(number(0), "root of a dataset's disk")?.to_le_bytes());
    encoded.extend(len_u64(inodes).to_le_bytes());
    // The time of inodes that have none of their own.
    encoded.extend(FILE_TIME.to_le_bytes());
    encoded.extend(0_u32.to_le_bytes());
    encoded.extend(to_u32(blocks, "blocks of a dataset's disk")?.to_le_bytes());
    // The rest is about features that the disk doesn't use.
    encoded.resize(SUPERBLOCK_BYTES, 0);
    Ok(encoded)
}

// The part of the disk after the inodes, which grows by whole blocks.
struct Content<'a> {
    disk: &'a File,

    blocks: u64,
}

impl Content<'_> {
    // Returns the first of the blocks that hold the content.
    fn append(&mut self, content: impl Read, bytes: u64) -> Result<u64> {
        let block = self.blocks;
        self.disk.seek(SeekFrom::Start(block * BLOCK_BYTES))?;
        if io::copy(&mut content.take(bytes), &mut self.disk)? < bytes {
            return Err(Error::internal(
                "a stored file is shorter than it should be",
            ));
        }

        self.blocks += bytes.div_ceil(BLOCK_BYTES);
        Ok(block)
    }
}
