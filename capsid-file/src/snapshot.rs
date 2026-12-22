use std::{
    collections::BTreeSet,
    ffi::{CStr, CString},
    fs::File,
    io::{self, Read},
    mem,
    os::fd::OwnedFd,
    path::Path,
    vec,
};

use capsid_protocol::{ContentDigest, HashingReader, HashingWriter};
use rustix::{
    fs::{self, FileType, Mode, OFlags},
    io::Errno,
};
use tempfile::TempDir;

use crate::{
    Entry, Error, MAX_BYTES, MAX_DEPTH, MAX_ENTRIES, MAX_METADATA, MAX_PATH, Node, Owner, Result,
    Root, Tree,
    filesystem::{AtomicEntry, cstring, names, reopen_pinned, selection},
    relative,
};

const SCRATCH_PREFIX: &str = "capsid-copy-";

pub(crate) const ROOT_NAME: &[u8] = b"root";

#[derive(Debug)]
pub struct Snapshot {
    pub(crate) tree: Tree,

    pub(crate) storage: TempDir,

    pub(crate) metadata: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Publication {
    pub entries: usize,

    pub bytes: u64,
}

struct CaptureDirectory {
    root: Root,

    path: Vec<u8>,

    names: vec::IntoIter<Vec<u8>>,
}

impl CaptureDirectory {
    fn create(root: Root, path: Vec<u8>, remaining: usize) -> Result<Self> {
        let names = names(&root)?;
        if names.len() > remaining {
            return Err(Error::invalid("copy tree exceeds its entry limit"));
        }

        let names = names.into_iter();
        Ok(Self { root, path, names })
    }
}

struct Selection {
    name: Vec<u8>,

    contents: bool,

    path: Vec<u8>,
}

impl Selection {
    fn of(path: &[u8]) -> Result<Self> {
        let selected = selection(path)?;
        let contents = selected.is_empty() || path.ends_with(b"/.");
        // Contents land in the destination itself, so the source directory's
        // name would only make the same files hash differently.
        let name = if contents {
            ROOT_NAME
        } else {
            selected
                .rsplit(|byte| *byte == b'/')
                .next()
                .filter(|name| !name.is_empty())
                .unwrap_or(ROOT_NAME)
        }
        .to_vec();
        Ok(Self {
            name,
            contents,
            path: selected,
        })
    }
}

struct Capture {
    snapshot: Snapshot,

    total: u64,
}

impl Snapshot {
    pub(crate) fn create(tree: Tree, scratch: &Path) -> Result<Self> {
        let storage = tempfile::Builder::new()
            .prefix(SCRATCH_PREFIX)
            .tempdir_in(scratch)?;
        Ok(Self {
            tree,
            storage,
            metadata: 0,
        })
    }

    pub fn capture(root: &Root, path: &[u8], scratch: &Path) -> Result<Self> {
        let selected = Selection::of(path)?;
        let tree = Tree {
            name: selected.name,
            contents: selected.contents,
            entries: Vec::new(),
        };
        let mut capture = Capture {
            snapshot: Self::create(tree, scratch)?,
            total: 0,
        };
        let (parent, name) = if selected.contents {
            (root.selected_directory(&selected.path)?, c".".to_owned())
        } else {
            root.parent(&selected.path)?
        };
        if let Some(directory) = capture.entry(&parent, &name, Vec::new(), 0)? {
            capture.walk(directory)?;
        }

        capture.snapshot.tree.validate()?;
        Ok(capture.snapshot)
    }

    pub fn tree(&self) -> &Tree {
        &self.tree
    }

    pub fn size_bytes(&self) -> u64 {
        self.tree.payload_bytes()
    }

    pub fn verify_source(&self, path: &[u8]) -> Result<()> {
        let selected = Selection::of(path)?;
        if self.tree.name != selected.name || self.tree.contents != selected.contents {
            return Err(Error::invalid(
                "received copy does not match the selected source",
            ));
        }
        Ok(())
    }

    pub(crate) fn add_entry(&mut self, entry: Entry) -> Result<()> {
        self.metadata += entry.metadata_bytes();
        if self.metadata > MAX_METADATA {
            return Err(Error::invalid("copy metadata exceeds its limit"));
        }

        self.tree.entries.push(entry);
        Ok(())
    }

    pub(crate) fn create_payload(&self, index: usize) -> Result<File> {
        let directory = Root::open(self.storage.path())?;
        Ok(File::from(fs::openat(
            &directory.fd,
            index.to_string(),
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )?))
    }

    // The bytes of the file entry at `index`.
    pub fn payload(&self, index: usize) -> Result<File> {
        let directory = Root::open(self.storage.path())?;
        Ok(File::from(fs::openat(
            &directory.fd,
            index.to_string(),
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?))
    }

    pub fn publish(
        &self,
        root: &Root,
        destination: &[u8],
        owner: Option<Owner>,
        durability: Durability,
    ) -> Result<Publication> {
        let (parent, name) = self.destination(root, destination)?;
        self.preflight(&parent, &name)?;
        let mut publisher = Publisher {
            snapshot: self,
            parent,
            name,
            owner,
            durability,
            selected: None,
            new_directories: Vec::new(),
        };
        for (index, entry) in self.tree.entries.iter().enumerate() {
            if let Err(error) = publisher.entry(index, entry) {
                let directories = publisher.finish_directories().err().map(Box::new);
                return Err(Error::Interrupted {
                    index,
                    source: Box::new(error),
                    directories,
                });
            }
        }

        // Children are complete before new directories become visible to the
        // application owner with the requested final permissions.
        publisher.finish_directories()?;
        Ok(Publication {
            entries: self.tree.entries.len(),
            bytes: self.size_bytes(),
        })
    }

    fn destination(&self, root: &Root, destination: &[u8]) -> Result<(Root, CString)> {
        let (parent, name) = root.parent(destination)?;
        let (parent, name) = if !self.tree.contents
            && parent
                .stat(&name)?
                .is_some_and(|stat| FileType::from_raw_mode(stat.st_mode) == FileType::Directory)
        {
            (parent.pin_directory(&name)?, cstring(&self.tree.name)?)
        } else {
            (parent, name)
        };
        if parent
            .stat(&name)?
            .is_some_and(|stat| FileType::from_raw_mode(stat.st_mode) == FileType::Symlink)
        {
            return Err(Error::invalid(
                "selected copy destination is a symbolic link",
            ));
        }
        Ok((parent, name))
    }

    fn preflight(&self, parent: &Root, name: &CString) -> Result<()> {
        let Some(directory) = preflight_entry(parent, name, &self.tree.entries[0].node)? else {
            return Ok(());
        };
        let mut missing = BTreeSet::<&[u8]>::new();
        for entry in self.tree.entries.iter().skip(1) {
            let (path, name) = entry.split();
            if missing.contains(path) {
                if matches!(entry.node, Node::Directory { .. }) {
                    missing.insert(&entry.path);
                }

                continue;
            }

            if preflight_entry(&directory.directory(path)?, &cstring(name)?, &entry.node)?.is_none()
                && matches!(entry.node, Node::Directory { .. })
            {
                missing.insert(&entry.path);
            }
        }
        Ok(())
    }
}

fn preflight_entry(parent: &Root, name: &CStr, node: &Node) -> Result<Option<Root>> {
    let Some(stat) = parent.stat(name)? else {
        return Ok(None);
    };
    let kind = FileType::from_raw_mode(stat.st_mode);
    if !matches!(
        kind,
        FileType::Directory | FileType::RegularFile | FileType::Symlink
    ) {
        return Err(Error::invalid(
            "copy cannot replace a special destination entry",
        ));
    }
    match (node, kind) {
        (Node::Directory { .. }, FileType::Directory) => Ok(Some(parent.pin_directory(name)?)),
        (Node::Directory { .. }, _) => Err(Error::invalid(
            "copy directory conflicts with a destination entry",
        )),
        (_, FileType::Directory) => Err(Error::invalid(
            "copy file conflicts with a destination directory",
        )),
        _ => Ok(None),
    }
}

impl Capture {
    // Keep traversal state on the heap and one descriptor per ancestor.
    // Recursive capture can exhaust the guest's 256 KiB worker stack.
    fn walk(&mut self, root: Root) -> Result<()> {
        let mut pending = vec![CaptureDirectory::create(
            root,
            Vec::new(),
            MAX_ENTRIES - self.snapshot.tree.entries.len(),
        )?];
        while let Some(frame) = pending.last_mut() {
            let Some(name) = frame.names.next() else {
                pending.pop();
                continue;
            };
            let mut path = frame.path.clone();
            if !path.is_empty() {
                path.push(b'/');
            }

            path.extend_from_slice(&name);
            let depth = pending.len();
            let parent = &pending[depth - 1].root;
            if let Some(directory) = self.entry(parent, &cstring(&name)?, path.clone(), depth)? {
                // Account for discovered siblings as well as visited nodes.
                // Otherwise each ancestor can queue another full directory
                // before the eventual tree-entry check rejects the source.
                let queued: usize = pending.iter().map(|frame| frame.names.len()).sum();
                let remaining = MAX_ENTRIES - self.snapshot.tree.entries.len() - queued;
                pending.push(CaptureDirectory::create(directory, path, remaining)?);
            }
        }
        Ok(())
    }

    fn entry(
        &mut self,
        parent: &Root,
        name: &CString,
        path: Vec<u8>,
        depth: usize,
    ) -> Result<Option<Root>> {
        let entries = &self.snapshot.tree.entries;
        if entries.len() >= MAX_ENTRIES || depth > MAX_DEPTH {
            return Err(Error::invalid("copy tree exceeds its entry or depth limit"));
        }

        relative(&path, entries.is_empty())?;
        let pinned = fs::openat(
            &parent.fd,
            name,
            OFlags::PATH | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?;
        let stat = fs::fstat(&pinned)?;
        let mode = stat.st_mode & 0o777;
        let (node, directory) = match FileType::from_raw_mode(stat.st_mode) {
            FileType::Directory => {
                let directory = parent.pin_directory(name)?;
                same_inode(&stat, &fs::fstat(&directory.fd)?)?;
                (Node::Directory { mode }, Some(directory))
            }
            FileType::RegularFile => (self.file(&pinned, &stat, mode)?, None),
            FileType::Symlink => (symlink(parent, name)?, None),
            _ => {
                return Err(Error::invalid(
                    "copy supports regular files, directories, and symbolic links only",
                ));
            }
        };
        self.snapshot.add_entry(Entry { path, node })?;
        Ok(directory)
    }

    fn file(&mut self, pinned: &OwnedFd, stat: &fs::Stat, mode: u32) -> Result<Node> {
        let input = reopen_pinned(pinned)?;
        same_inode(stat, &fs::fstat(&input)?)?;
        let remaining = MAX_BYTES.saturating_sub(self.total);
        let metadata = input.metadata()?;
        if !metadata.is_file() || metadata.len() > remaining {
            return Err(Error::invalid("copy payload exceeds its byte limit"));
        }

        let index = self.snapshot.tree.entries.len();
        let mut output = HashingWriter::new(self.snapshot.create_payload(index)?);
        io::copy(&mut input.take(remaining.saturating_add(1)), &mut output)?;
        if output.length() > remaining {
            return Err(Error::invalid("copy source grew beyond its byte limit"));
        }

        self.total += output.length();
        Ok(Node::File {
            mode,
            bytes: output.length(),
            digest: output.digest(),
        })
    }
}

fn symlink(parent: &Root, name: &CStr) -> Result<Node> {
    let mut target = vec![0; MAX_PATH + 1];
    let length = fs::readlinkat_raw(&parent.fd, name, &mut target)?;
    if length > MAX_PATH {
        return Err(Error::invalid("copy link exceeds its limit"));
    }

    target.truncate(length);
    Ok(Node::Symlink { target })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Durability {
    Synced,

    // For files whose filesystem does not outlive the process that reads
    // them, such as code delivered into a disposable sandbox.
    Unsynced,
}

struct Publisher<'a> {
    snapshot: &'a Snapshot,

    parent: Root,

    name: CString,

    owner: Option<Owner>,

    durability: Durability,

    selected: Option<Root>,

    new_directories: Vec<(Vec<u8>, u32)>,
}

impl Publisher<'_> {
    fn entry(&mut self, index: usize, entry: &Entry) -> Result<()> {
        let (parent, name) = if index == 0 {
            (self.parent.duplicate()?, self.name.clone())
        } else {
            let selected = self
                .selected
                .as_ref()
                .ok_or_else(|| Error::invalid("missing destination root directory"))?;
            let (path, name) = entry.split();
            (selected.directory(path)?, cstring(name)?)
        };
        match &entry.node {
            Node::Directory { mode } => self.directory(index, entry, &parent, &name, *mode),
            Node::File {
                mode,
                bytes,
                digest,
            } => self.file(index, &parent, &name, *mode, *bytes, digest),
            Node::Symlink { target } => {
                AtomicEntry::symlink(&parent, target)?.commit(&name, self.owner, 0, self.durability)
            }
        }
    }

    fn directory(
        &mut self,
        index: usize,
        entry: &Entry,
        parent: &Root,
        name: &CString,
        mode: u32,
    ) -> Result<()> {
        let created = match fs::mkdirat(&parent.fd, name, Mode::RUSR | Mode::WUSR | Mode::XUSR) {
            Ok(()) => true,
            Err(Errno::EXIST) => false,
            Err(error) => return Err(error.into()),
        };
        let directory = if index == 0 {
            parent.pin_directory(name)?
        } else {
            parent.directory(name.as_bytes())?
        };
        if created {
            self.new_directories.push((entry.path.clone(), mode));
        }

        if index == 0 {
            self.selected = Some(directory);
        }

        if self.durability == Durability::Synced {
            fs::fsync(&parent.fd)?;
        }
        Ok(())
    }

    fn file(
        &self,
        index: usize,
        parent: &Root,
        name: &CString,
        mode: u32,
        bytes: u64,
        digest: &ContentDigest,
    ) -> Result<()> {
        let mut input =
            HashingReader::new(self.snapshot.payload(index)?.take(bytes.saturating_add(1)));
        let mut output = AtomicEntry::file(parent)?;
        io::copy(&mut input, output.output()?)?;
        if input.length() != bytes || input.digest() != *digest {
            return Err(Error::invalid("staged copy payload checksum mismatch"));
        }

        output.commit(name, self.owner, mode, self.durability)
    }

    fn finish_directories(&mut self) -> Result<()> {
        let directories = mem::take(&mut self.new_directories);
        if directories.is_empty() {
            return Ok(());
        }

        let root = self
            .selected
            .as_ref()
            .ok_or_else(|| Error::invalid("missing copied directory root"))?;
        let mut failure = None;
        for (path, mode) in directories.into_iter().rev() {
            if let Err(error) = finish_directory(root, &path, mode, self.owner, self.durability) {
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

fn finish_directory(
    root: &Root,
    path: &[u8],
    mode: u32,
    owner: Option<Owner>,
    durability: Durability,
) -> Result<()> {
    let file = File::from(root.directory(path)?.fd);
    if let Some(owner) = owner {
        owner.apply(&file)?;
    }

    fs::fchmod(&file, Mode::from_raw_mode(mode))?;
    if durability == Durability::Synced {
        fs::fsync(&file)?;
    }
    Ok(())
}

fn same_inode(expected: &fs::Stat, actual: &fs::Stat) -> Result<()> {
    if expected.st_dev != actual.st_dev
        || expected.st_ino != actual.st_ino
        || FileType::from_raw_mode(expected.st_mode) != FileType::from_raw_mode(actual.st_mode)
    {
        return Err(Error::invalid("copy source changed during selection"));
    }
    Ok(())
}
