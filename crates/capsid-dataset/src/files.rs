use std::{
    collections::BTreeSet,
    fs::{self, File, FileTimes},
    future::Future,
    io::{self, ErrorKind, Write},
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
    process,
    time::SystemTime,
};

use capsid_artifact::{Incoming, Pieces, read_piece};
use capsid_core::{IgnoreNotFound, Scratch, files, len_u64};
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, allocated_in};
use capsid_model::{
    ProjectId, RequestId,
    dataset::{Entry, MAX_MANIFEST_BYTES, Manifest, Missing},
};
use capsid_protocol::ContentDigest;
use tokio::task;

use crate::{Key, scan::Scanned};

// Programs see these modes in the versions that they mount.
const REGULAR: u32 = 0o644;

const EXECUTABLE: u32 = 0o755;

pub(crate) fn pieces(root: &StateRoot, project: ProjectId) -> Pieces {
    Pieces::new(root.datasets_of(project).objects()).with_mode(REGULAR)
}

pub(crate) fn object(root: &StateRoot, project: ProjectId, digest: &ContentDigest) -> PathBuf {
    pieces(root, project).path(digest)
}

// Where a file is written before its digest is known or checked. Several
// writers may have the same content at once, so each has its own.
pub(crate) fn receiving(root: &StateRoot, project: ProjectId) -> Result<Scratch> {
    let objects = root.datasets_of(project).objects();
    files::private_directory(&objects)?;
    Ok(Scratch::new(
        objects.join(format!("{}.receiving", RequestId::new())),
    ))
}

// Linked files share their permissions, so one that can be run is another copy.
pub(crate) fn executable(root: &StateRoot, project: ProjectId, digest: &ContentDigest) -> PathBuf {
    root.datasets_of(project)
        .objects()
        .join(format!("{}.executable", digest.hex()))
}

// The files of the manifest that this host lacks, with how much it has of each.
// The sizes decide what a version costs, so they have to be those of the files.
pub fn missing(root: &StateRoot, project: ProjectId, manifest: &Manifest) -> Result<Vec<Missing>> {
    let pieces = pieces(root, project);
    let mut missing = Vec::new();
    for (digest, bytes) in manifest.objects() {
        match fs::metadata(pieces.path(digest)).ignore_not_found()? {
            Some(metadata) if metadata.len() == bytes => {}
            Some(metadata) => {
                return Err(Error::invalid(format!(
                    "file {digest} has {} bytes, not {bytes}",
                    metadata.len()
                )));
            }
            None => missing.push(Missing {
                digest: digest.clone(),
                bytes,
                offset: pieces.held(digest, bytes)?,
            }),
        }
    }
    Ok(missing)
}

// Adds a piece of a file and returns how much of it this host has now. `most`
// bounds what the project has here, with the files that no version names.
pub fn receive(
    root: &StateRoot,
    project: ProjectId,
    file: &Missing,
    piece: &[u8],
    most: Option<u64>,
) -> Result<u64> {
    let incoming = Incoming {
        digest: &file.digest,
        bytes: file.bytes,
        offset: file.offset,
    };
    pieces(root, project).receive(incoming, piece, |added| {
        if let Some(most) = most
            && allocated_in(&root.datasets_of(project).objects())?.saturating_add(added) > most
        {
            return Err(Error::quota_exceeded(
                "the project has too many files that no version of a dataset names; those of old uploads go after a day",
            ));
        }
        Ok(())
    })
}

pub(crate) fn read_manifest(root: &StateRoot, key: &Key) -> Result<Vec<u8>> {
    fs::read(manifest_path(root, key)).map_err(absent)
}

// One file that a version this host holds lists.
pub fn open(root: &StateRoot, key: &Key, file: &ContentDigest) -> Result<File> {
    let manifest = Manifest::decode(&read_manifest(root, key)?)?;
    let listed = manifest
        .entries
        .values()
        .any(|entry| matches!(entry, Entry::File { digest, .. } if digest == file));
    if !listed {
        return Err(Error::not_found(format!("the version has no file {file}")));
    }
    File::open(object(root, key.project, file)).map_err(absent)
}

// Where the file at `path` of the version is, for as long as the version stays.
pub fn stored_path(root: &StateRoot, key: &Key, path: &str) -> Result<PathBuf> {
    let manifest = Manifest::decode(&read_manifest(root, key)?)?;
    match manifest.entries.get(path) {
        Some(Entry::File { digest, .. }) => Ok(object(root, key.project, digest)),
        _ => Err(Error::not_found(format!("the version has no file {path}"))),
    }
}

// A piece of the manifest, or of one of the files it lists.
pub fn read(
    root: &StateRoot,
    key: &Key,
    file: Option<&ContentDigest>,
    offset: u64,
    limit: usize,
) -> Result<Vec<u8>> {
    match file {
        Some(digest) => read_piece(open(root, key, digest)?, offset, limit),
        None => read_piece(
            File::open(manifest_path(root, key)).map_err(absent)?,
            offset,
            limit,
        ),
    }
}

fn absent(error: io::Error) -> Error {
    if error.kind() == ErrorKind::NotFound {
        Error::busy("the dataset has not reached this controller yet")
    } else {
        error.into()
    }
}

fn manifest_path(root: &StateRoot, key: &Key) -> PathBuf {
    key.directory(root).manifests().join(key.manifest.hex())
}

// Whether this host has the version with all its files: the manifest is stored
// last.
pub fn holds(root: &StateRoot, key: &Key) -> bool {
    manifest_path(root, key).is_file()
}

// Stores the manifest once every file it names is here.
pub fn store_manifest(root: &StateRoot, project: ProjectId, manifest: &Manifest) -> Result<Key> {
    let lacking = missing(root, project, manifest)?;
    if let Some(first) = lacking.first() {
        return Err(Error::conflict(format!(
            "{} files of the version were not sent yet, such as {}",
            lacking.len(),
            first.digest
        )));
    }

    let bytes = manifest.encode()?;
    let key = Key {
        project,
        manifest: ContentDigest::of(&bytes),
    };
    files::private_directory(&key.directory(root).manifests())?;
    files::atomic_write(&manifest_path(root, &key), |file| file.write_all(&bytes))?;
    Ok(key)
}

// Takes copies of scanned files, so that what wrote them can go on changing its
// own.
pub(crate) fn adopt(root: &StateRoot, project: ProjectId, scanned: &Scanned) -> Result<Key> {
    for file in missing(root, project, &scanned.manifest)? {
        let source = scanned
            .sources
            .get(&file.digest)
            .ok_or_else(|| Error::internal("a scanned file has no source"))?;
        let copy = receiving(root, project)?;
        // The kernel shares the blocks where the filesystem can.
        fs::copy(source, copy.path())?;
        let copied = File::open(copy.path())?;
        copied.sync_all()?;
        if ContentDigest::read(copied)? != file.digest {
            return Err(Error::conflict("a file changed while it was read"));
        }

        pieces(root, project).publish(copy.path(), &file.digest)?;
    }
    store_manifest(root, project, &scanned.manifest)
}

// Copies a version from a holder. `request` reads the manifest without a digest,
// or a file from an offset.
pub async fn fetch<F, R>(root: &StateRoot, key: &Key, mut request: F) -> Result<()>
where
    F: FnMut(Option<ContentDigest>, u64) -> R,
    R: Future<Output = Result<Vec<u8>>>,
{
    if holds(root, key) {
        return Ok(());
    }

    let mut bytes = Vec::new();
    while ContentDigest::of(&bytes) != key.manifest {
        let piece = request(None, len_u64(bytes.len())).await?;
        if piece.is_empty() || bytes.len() + piece.len() > MAX_MANIFEST_BYTES {
            return Err(Error::invalid(
                "a dataset's manifest differs from its digest",
            ));
        }

        bytes.extend(piece);
    }

    let manifest = Manifest::decode(&bytes)?;
    for mut file in task::block_in_place(|| missing(root, key.project, &manifest))? {
        loop {
            let piece = if file.offset < file.bytes {
                request(Some(file.digest.clone()), file.offset).await?
            } else {
                Vec::new()
            };
            if piece.is_empty() && file.offset < file.bytes {
                return Err(Error::invalid(
                    "a dataset's file is shorter than it should be",
                ));
            }

            file.offset = task::block_in_place(|| receive(root, key.project, &file, &piece, None))?;
            if pieces(root, key.project).holds(&file.digest) {
                break;
            }
        }
    }

    task::block_in_place(|| store_manifest(root, key.project, &manifest))?;
    Ok(())
}

// Sends a version to a controller. `send` adds a piece to a file and returns how
// much of it the controller has. The manifest goes last, as one more file.
pub async fn upload<F, R>(root: &StateRoot, key: &Key, piece: usize, mut send: F) -> Result<()>
where
    F: FnMut(Missing, Vec<u8>) -> R,
    R: Future<Output = Result<u64>>,
{
    let encoded = task::block_in_place(|| read_manifest(root, key))?;
    let manifest = Manifest::decode(&encoded)?;
    let mut files: Vec<(ContentDigest, u64)> = manifest
        .objects()
        .into_iter()
        .map(|(digest, bytes)| (digest.clone(), bytes))
        .collect();
    files.push((key.manifest.clone(), len_u64(encoded.len())));
    for (digest, bytes) in files {
        let source = (digest != key.manifest).then_some(&digest);
        let mut file = Missing {
            digest: digest.clone(),
            bytes,
            offset: 0,
        };
        // The first piece is empty and asks what is there.
        file.offset = send(file.clone(), Vec::new()).await?;
        while file.offset < bytes {
            let data = task::block_in_place(|| read(root, key, source, file.offset, piece))?;
            if data.is_empty() {
                return Err(Error::internal(
                    "a stored file is shorter than it should be",
                ));
            }

            file.offset = send(file.clone(), data).await?;
        }
    }
    Ok(())
}

// Stores the version whose manifest was received as a file.
pub fn complete(root: &StateRoot, key: &Key) -> Result<Manifest> {
    let path = if holds(root, key) {
        manifest_path(root, key)
    } else {
        object(root, key.project, &key.manifest)
    };
    let manifest = Manifest::decode(&fs::read(path).map_err(absent)?)?;
    store_manifest(root, key.project, &manifest)?;
    Ok(manifest)
}

// The directory that sandboxes mount, whether or not it exists.
pub(crate) fn checked_out(root: &StateRoot, key: &Key) -> PathBuf {
    root.dataset_tree(key.project, &key.manifest)
}

// Lays the version out as a directory, once for every sandbox on this host. Its
// files are links to the stored ones and take no room, but content that it has
// twice is copied: to a sandbox, two links would be one file.
pub fn check_out(root: &StateRoot, key: &Key) -> Result<PathBuf> {
    let tree = checked_out(root, key);
    if tree.is_dir() {
        // The cache removes what was used longest ago.
        File::open(&tree)?.set_times(FileTimes::new().set_modified(SystemTime::now()))?;
        return Ok(tree);
    }

    let manifest = Manifest::decode(&read_manifest(root, key)?)?;
    let staging = tree.with_extension("tmp");
    fs::remove_dir_all(&staging).ignore_not_found()?;
    files::private_directory(&key.directory(root).trees())?;
    let staging = Scratch::new(staging);
    fs::create_dir(staging.path())?;
    let mut linked = BTreeSet::new();
    for (name, entry) in &manifest.entries {
        let path = staging.path().join(name);
        match entry {
            Entry::Directory => fs::create_dir(path)?,
            Entry::Link { target } => symlink(target, path)?,
            Entry::File {
                digest, executable, ..
            } => {
                let stored = if *executable {
                    runnable(root, key.project, digest)?
                } else {
                    object(root, key.project, digest)
                };
                if linked.contains(&stored) {
                    fs::copy(&stored, path)?;
                } else {
                    fs::hard_link(&stored, path)?;
                    linked.insert(stored);
                }
            }
        }
    }

    readable(staging.path(), &manifest)?;
    staging.persist(&tree)?;
    capsid_host::sync_directory(key.directory(root).trees())?;
    Ok(tree)
}

// The copy of a stored file that can be run, made the first time.
fn runnable(root: &StateRoot, project: ProjectId, digest: &ContentDigest) -> Result<PathBuf> {
    let copy = executable(root, project, digest);
    if !copy.is_file() {
        let staging = Scratch::new(copy.with_extension(format!("{}.tmp", process::id())));
        fs::copy(object(root, project, digest), staging.path())?;
        fs::set_permissions(staging.path(), fs::Permissions::from_mode(EXECUTABLE))?;
        staging.persist(&copy)?;
    }
    Ok(copy)
}

// A sandbox may run as any user. Only a mount leads here, since the directories
// above are private.
fn readable(tree: &Path, manifest: &Manifest) -> Result<()> {
    let mode = fs::Permissions::from_mode(0o755);
    fs::set_permissions(tree, mode.clone())?;
    for (name, entry) in &manifest.entries {
        if *entry == Entry::Directory {
            fs::set_permissions(tree.join(name), mode.clone())?;
        }
    }
    Ok(())
}
