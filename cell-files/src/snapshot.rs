use std::{
    fs::File,
    io::{self, Read, Write},
    path::Path,
};

use rustix::fs::{self, FileType, Mode, OFlags};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

use crate::{
    Entry, MAX_BYTES, MAX_DEPTH, MAX_ENTRIES, MAX_METADATA, MAX_PATH, Node, Owner, Root, Tree,
    filesystem::{AtomicEntry, cstring, names, reopen_pinned, selection},
    invalid, relative,
};

/// Immutable metadata and numbered opaque file payloads in private scratch space.
/// Symlinks and received names are never materialized in the scratch directory.
#[derive(Debug)]
pub struct Snapshot {
    pub(crate) tree: Tree,
    pub(crate) storage: TempDir,
    pub(crate) bytes: u64,
    pub(crate) metadata: usize,
}

/// Confirmed publication counts. A directory merge is atomic per file, not for
/// the entire tree; an I/O error can follow earlier successful entry replacements.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Publication {
    /// Entries processed, including the selected root.
    pub entries: usize,
    /// Regular-file bytes written.
    pub bytes: u64,
}

struct CaptureDirectory {
    root: Root,
    path: Vec<u8>,
    names: std::vec::IntoIter<Vec<u8>>,
}

impl CaptureDirectory {
    fn create(root: Root, path: Vec<u8>, remaining: usize) -> io::Result<Self> {
        let names = names(&root)?;
        if names.len() > remaining {
            return Err(invalid("copy tree exceeds its entry limit"));
        }
        let names = names.into_iter();
        Ok(Self { root, path, names })
    }
}

impl Snapshot {
    /// Capture one selected file, directory, or symlink without following source
    /// entries. The caller chooses scratch storage independently of peer paths.
    pub fn capture(root: &Root, path: &[u8], scratch: &Path) -> io::Result<Self> {
        let selected = selection(path)?;
        let name = selected
            .rsplit(|byte| *byte == b'/')
            .next()
            .filter(|name| !name.is_empty())
            .unwrap_or(b"root")
            .to_vec();
        let contents = selected.is_empty() || path.ends_with(b"/.");
        let storage = tempfile::Builder::new()
            .prefix("cell-copy-")
            .tempdir_in(scratch)?;
        let mut snapshot = Self {
            tree: Tree {
                name,
                contents,
                entries: Vec::new(),
            },
            storage,
            bytes: 0,
            metadata: 0,
        };
        let (parent, name) = if contents {
            (root.selected_directory(&selected)?, c".".to_owned())
        } else {
            root.parent(&selected)?
        };
        let mut total = 0;
        if let Some(root) = snapshot.capture_entry(&parent, &name, Vec::new(), &mut total, 0)? {
            // Keep traversal state on the heap and one descriptor per ancestor.
            // Recursive capture can exhaust the guest's 256 KiB worker stack.
            let mut pending = vec![CaptureDirectory::create(
                root,
                Vec::new(),
                MAX_ENTRIES - snapshot.tree.entries.len(),
            )?];
            while !pending.is_empty() {
                let depth = pending.len();
                let frame = pending
                    .last_mut()
                    .ok_or_else(|| invalid("missing copy directory"))?;
                let Some(name) = frame.names.next() else {
                    pending.pop();
                    continue;
                };
                let mut path = frame.path.clone();
                if !path.is_empty() {
                    path.push(b'/');
                }
                path.extend_from_slice(&name);
                if let Some(root) = snapshot.capture_entry(
                    &frame.root,
                    &cstring(&name)?,
                    path.clone(),
                    &mut total,
                    depth,
                )? {
                    // Account for discovered siblings as well as visited nodes.
                    // Otherwise each ancestor can queue another full directory
                    // before the eventual tree-entry check rejects the source.
                    let queued: usize = pending.iter().map(|frame| frame.names.len()).sum();
                    let remaining = MAX_ENTRIES - snapshot.tree.entries.len() - queued;
                    pending.push(CaptureDirectory::create(root, path, remaining)?);
                }
            }
        }
        snapshot.bytes = snapshot.tree.validate()?;
        Ok(snapshot)
    }

    /// Validated manifest, suitable for request identity and inspection.
    pub fn tree(&self) -> &Tree {
        &self.tree
    }

    /// Verified regular-file payload bytes in this snapshot.
    pub fn size_bytes(&self) -> u64 {
        self.bytes
    }

    /// Bind received metadata to the requested source selection. A peer cannot
    /// substitute another basename to redirect a copy into a different sibling.
    pub fn verify_source(&self, path: &[u8]) -> io::Result<()> {
        let selected = selection(path)?;
        let name = selected
            .rsplit(|byte| *byte == b'/')
            .next()
            .filter(|name| !name.is_empty())
            .unwrap_or(b"root");
        let contents = selected.is_empty() || path.ends_with(b"/.");
        if self.tree.name != name || self.tree.contents != contents {
            return Err(invalid("received copy does not match the selected source"));
        }
        Ok(())
    }

    fn add_entry(&mut self, entry: Entry) -> io::Result<()> {
        self.metadata += entry.path.len()
            + match &entry.node {
                Node::Symlink { target } => target.len(),
                _ => 0,
            };
        if self.metadata > MAX_METADATA {
            return Err(invalid("copy metadata exceeds its limit"));
        }
        self.tree.entries.push(entry);
        Ok(())
    }

    fn capture_entry(
        &mut self,
        parent: &Root,
        name: &std::ffi::CString,
        path: Vec<u8>,
        total: &mut u64,
        depth: usize,
    ) -> io::Result<Option<Root>> {
        if self.tree.entries.len() >= MAX_ENTRIES || depth > MAX_DEPTH {
            return Err(invalid("copy tree exceeds its entry or depth limit"));
        }
        relative(&path, self.tree.entries.is_empty())?;
        let pinned = fs::openat(
            &parent.fd,
            name,
            OFlags::PATH | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?;
        let stat = fs::fstat(&pinned)?;
        let index = self.tree.entries.len();
        let mode = stat.st_mode & 0o777;
        match FileType::from_raw_mode(stat.st_mode) {
            FileType::Directory => {
                let directory = Root {
                    fd: fs::openat(
                        &parent.fd,
                        name,
                        OFlags::RDONLY
                            | OFlags::DIRECTORY
                            | OFlags::NOFOLLOW
                            | OFlags::CLOEXEC
                            | OFlags::NONBLOCK,
                        Mode::empty(),
                    )?,
                };
                same_inode(&stat, &fs::fstat(&directory.fd)?)?;
                self.add_entry(Entry {
                    path: path.clone(),
                    node: Node::Directory { mode },
                })?;
                return Ok(Some(directory));
            }
            FileType::RegularFile => {
                let mut input = reopen_pinned(&pinned)?;
                let actual = fs::fstat(&input)?;
                same_inode(&stat, &actual)?;
                if !input.metadata()?.is_file()
                    || input.metadata()?.len() > MAX_BYTES.saturating_sub(*total)
                {
                    return Err(invalid("copy payload exceeds its byte limit"));
                }
                let mut output = self.create_payload(index)?;
                let mut digest = Sha256::new();
                let mut length = 0_u64;
                let mut bytes = vec![0; 16 * 1024];
                loop {
                    let count = input.read(&mut bytes)?;
                    if count == 0 {
                        break;
                    }
                    *total = total
                        .checked_add(count as u64)
                        .ok_or_else(|| invalid("copy size overflow"))?;
                    if *total > MAX_BYTES {
                        return Err(invalid("copy source grew beyond its byte limit"));
                    }
                    output.write_all(&bytes[..count])?;
                    digest.update(&bytes[..count]);
                    length += count as u64;
                }
                self.add_entry(Entry {
                    path,
                    node: Node::File {
                        mode,
                        bytes: length,
                        sha256: format!("{:x}", digest.finalize()),
                    },
                })?;
            }
            FileType::Symlink => {
                let mut target = vec![0; MAX_PATH + 1];
                let length = fs::readlinkat_raw(&parent.fd, name, &mut target)?;
                if length > MAX_PATH {
                    return Err(invalid("copy link exceeds its limit"));
                }
                self.add_entry(Entry {
                    path,
                    node: Node::Symlink {
                        target: target[..length].to_vec(),
                    },
                })?;
            }
            _ => {
                return Err(invalid(
                    "copy supports regular files, directories, and symbolic links only",
                ));
            }
        }
        Ok(None)
    }

    pub(crate) fn create_payload(&self, index: usize) -> io::Result<File> {
        let directory = Root::open(self.storage.path())?;
        Ok(File::from(fs::openat(
            &directory.fd,
            index.to_string(),
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )?))
    }

    pub(crate) fn payload(&self, index: usize) -> io::Result<File> {
        let directory = Root::open(self.storage.path())?;
        Ok(File::from(fs::openat(
            &directory.fd,
            index.to_string(),
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?))
    }

    /// Merge into a selected destination. Files and links replace directory
    /// entries atomically. Existing destination files are never truncated through
    /// a symlink or hard link. Parent directories must be actual directories.
    pub fn publish(
        &self,
        root: &Root,
        destination: &[u8],
        owner: Option<Owner>,
    ) -> io::Result<Publication> {
        let bytes = self.bytes;
        let (parent, name) = root.parent(destination)?;
        let existing = parent.stat(&name)?;
        let (parent, name) = if existing
            .as_ref()
            .is_some_and(|stat| FileType::from_raw_mode(stat.st_mode) == FileType::Directory)
            && !self.tree.contents
        {
            (parent.pin_directory(&name)?, cstring(&self.tree.name)?)
        } else {
            (parent, name)
        };
        if parent
            .stat(&name)?
            .as_ref()
            .is_some_and(|stat| FileType::from_raw_mode(stat.st_mode) == FileType::Symlink)
        {
            return Err(invalid("selected copy destination is a symbolic link"));
        }
        self.preflight(&parent, &name)?;
        let mut new_directories = Vec::new();
        let mut selected = None;
        for (index, entry) in self.tree.entries.iter().enumerate() {
            let result = (|| -> io::Result<()> {
                let (entry_parent, entry_name) = if index == 0 {
                    (parent.duplicate()?, name.clone())
                } else {
                    let selected: &Root = selected
                        .as_ref()
                        .ok_or_else(|| invalid("missing destination root directory"))?;
                    let split = entry.path.iter().rposition(|byte| *byte == b'/');
                    let (path, name) = split.map_or((&b""[..], entry.path.as_slice()), |index| {
                        (&entry.path[..index], &entry.path[index + 1..])
                    });
                    (selected.directory(path)?, cstring(name)?)
                };
                match &entry.node {
                    Node::Directory { mode } => {
                        let created = match fs::mkdirat(
                            &entry_parent.fd,
                            &entry_name,
                            Mode::RUSR | Mode::WUSR | Mode::XUSR,
                        ) {
                            Ok(()) => true,
                            Err(rustix::io::Errno::EXIST) => false,
                            Err(error) => return Err(error.into()),
                        };
                        let directory = if index == 0 {
                            entry_parent.pin_directory(&entry_name)?
                        } else {
                            entry_parent.directory(entry_name.as_bytes())?
                        };
                        if created {
                            new_directories.push((entry.path.clone(), *mode));
                        }
                        if index == 0 {
                            selected = Some(directory);
                        }
                        fs::fsync(&entry_parent.fd)?;
                    }
                    Node::File {
                        mode,
                        bytes,
                        sha256,
                    } => {
                        let mut input = self.payload(index)?;
                        let mut output = AtomicEntry::file(&entry_parent)?;
                        let mut digest = Sha256::new();
                        let mut copied = 0_u64;
                        let mut buffer = [0; 16 * 1024];
                        loop {
                            let count = input.read(&mut buffer)?;
                            if count == 0 {
                                break;
                            }
                            copied += count as u64;
                            if copied > *bytes {
                                return Err(invalid("staged copy payload grew"));
                            }
                            digest.update(&buffer[..count]);
                            output.output()?.write_all(&buffer[..count])?;
                        }
                        if copied != *bytes || format!("{:x}", digest.finalize()) != *sha256 {
                            return Err(invalid("staged copy payload checksum mismatch"));
                        }
                        output.commit(&entry_name, owner, *mode)?;
                    }
                    Node::Symlink { target } => AtomicEntry::symlink(&entry_parent, target)?
                        .commit(&entry_name, owner, 0)?,
                }
                Ok(())
            })();
            if let Err(error) = result {
                let finalization = finish_directories(selected.as_ref(), new_directories, owner)
                    .err()
                    .map(|error| format!("; directory metadata also failed: {error}"))
                    .unwrap_or_default();
                return Err(io::Error::new(
                    error.kind(),
                    format!(
                        "copy publication stopped at entry {index}; earlier entries may have changed: {error}{finalization}"
                    ),
                ));
            }
        }
        // Children are complete before new directories become visible to the
        // application owner with the requested final permissions.
        finish_directories(selected.as_ref(), new_directories, owner)?;
        Ok(Publication {
            entries: self.tree.entries.len(),
            bytes,
        })
    }

    fn preflight(&self, parent: &Root, name: &std::ffi::CString) -> io::Result<()> {
        let stat = parent.stat(name)?;
        if let Some(stat) = &stat {
            ordinary_destination(stat)?;
        }
        let directory = match (&self.tree.entries[0].node, stat) {
            (Node::Directory { .. }, Some(stat))
                if FileType::from_raw_mode(stat.st_mode) == FileType::Directory =>
            {
                parent.pin_directory(name)?
            }
            (Node::Directory { .. }, Some(_)) => {
                return Err(invalid("copy directory conflicts with a destination entry"));
            }
            (Node::Directory { .. }, None) => return Ok(()),
            (_, Some(stat)) if FileType::from_raw_mode(stat.st_mode) == FileType::Directory => {
                return Err(invalid("copy file conflicts with a destination directory"));
            }
            _ => return Ok(()),
        };
        let mut missing = std::collections::BTreeSet::<Vec<u8>>::new();
        for entry in self.tree.entries.iter().skip(1) {
            let split = entry.path.iter().rposition(|byte| *byte == b'/');
            let (path, name) = split.map_or((&b""[..], entry.path.as_slice()), |index| {
                (&entry.path[..index], &entry.path[index + 1..])
            });
            if missing.contains(path) {
                if matches!(entry.node, Node::Directory { .. }) {
                    missing.insert(entry.path.clone());
                }
                continue;
            }
            let parent = directory.directory(path)?;
            let stat = parent.stat(&cstring(name)?)?;
            if let Some(stat) = &stat {
                ordinary_destination(stat)?;
            }
            match (&entry.node, stat) {
                (Node::Directory { .. }, Some(stat))
                    if FileType::from_raw_mode(stat.st_mode) == FileType::Directory =>
                {
                    directory.directory(&entry.path)?;
                }
                (Node::Directory { .. }, Some(_)) => {
                    return Err(invalid("copy directory conflicts with a destination entry"));
                }
                (Node::Directory { .. }, None) => {
                    missing.insert(entry.path.clone());
                }
                (_, Some(stat)) if FileType::from_raw_mode(stat.st_mode) == FileType::Directory => {
                    return Err(invalid("copy file conflicts with a destination directory"));
                }
                _ => {}
            }
        }
        Ok(())
    }
}

fn ordinary_destination(stat: &fs::Stat) -> io::Result<()> {
    if !matches!(
        FileType::from_raw_mode(stat.st_mode),
        FileType::Directory | FileType::RegularFile | FileType::Symlink
    ) {
        return Err(invalid("copy cannot replace a special destination entry"));
    }
    Ok(())
}

fn finish_directories(
    root: Option<&Root>,
    directories: Vec<(Vec<u8>, u32)>,
    owner: Option<Owner>,
) -> io::Result<()> {
    if directories.is_empty() {
        return Ok(());
    }
    let root = root.ok_or_else(|| invalid("missing copied directory root"))?;
    let mut failure = None;
    for (path, mode) in directories.into_iter().rev() {
        let result = (|| -> io::Result<()> {
            let file = File::from(root.directory(&path)?.fd);
            if let Some(owner) = owner {
                owner.apply(&file)?;
            }
            fs::fchmod(&file, Mode::from_raw_mode(mode))?;
            fs::fsync(&file)?;
            Ok(())
        })();
        if let Err(error) = result {
            failure.get_or_insert(error);
        }
    }
    failure.map_or(Ok(()), Err)
}

fn same_inode(expected: &fs::Stat, actual: &fs::Stat) -> io::Result<()> {
    if expected.st_dev != actual.st_dev
        || expected.st_ino != actual.st_ino
        || FileType::from_raw_mode(expected.st_mode) != FileType::from_raw_mode(actual.st_mode)
    {
        return Err(invalid("copy source changed during selection"));
    }
    Ok(())
}
