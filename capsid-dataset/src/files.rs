use std::{
    fs::{self, File, FileTimes},
    future::Future,
    io::{self, ErrorKind, Read, Seek, SeekFrom, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
    process,
    time::SystemTime,
};

use capsid_core::{IgnoreNotFound, Scratch, files, len_u64, units::GIB};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    ProjectId,
    dataset::{Entry, MAX_MANIFEST_BYTES, Manifest, Missing},
};
use capsid_protocol::ContentDigest;
use tokio::task;

use crate::{Key, cache::size, scan::Scanned};

// Uploads leave this much of the disk to everything else.
const MIN_FREE_BYTES: u64 = GIB;

const READ_ONLY: u32 = 0o444;

const READ_ONLY_EXECUTABLE: u32 = 0o555;

pub(crate) fn object(root: &StateRoot, project: ProjectId, digest: &ContentDigest) -> PathBuf {
    root.datasets_of(project).objects().join(digest.hex())
}

// What an interrupted copy of a file left, which the next one goes on from.
pub(crate) fn partial(root: &StateRoot, project: ProjectId, digest: &ContentDigest) -> PathBuf {
    root.datasets_of(project)
        .objects()
        .join(format!("{}.partial", digest.hex()))
}

// Linked files share their permissions, so one that can be run is another copy.
fn executable(root: &StateRoot, project: ProjectId, digest: &ContentDigest) -> PathBuf {
    root.datasets_of(project)
        .objects()
        .join(format!("{}.executable", digest.hex()))
}

fn held(root: &StateRoot, project: ProjectId, digest: &ContentDigest) -> Result<u64> {
    let metadata = fs::metadata(partial(root, project, digest)).ignore_not_found()?;
    Ok(metadata.map_or(0, |metadata| metadata.len()))
}

// The files of the manifest that this host lacks, with how much it has of each.
// The sizes decide what a version costs, so they have to be those of the files.
pub fn missing(root: &StateRoot, project: ProjectId, manifest: &Manifest) -> Result<Vec<Missing>> {
    let mut missing = Vec::new();
    for (digest, bytes) in manifest.objects() {
        match fs::metadata(object(root, project, digest)).ignore_not_found()? {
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
                offset: held(root, project, digest)?.min(bytes),
            }),
        }
    }
    Ok(missing)
}

// Adds a piece of a file and returns how much of it this host has now. The file
// counts once it is complete and its content matches its digest. `most` bounds
// what the project has here, with the files that no version names.
pub fn receive(
    root: &StateRoot,
    project: ProjectId,
    file: &Missing,
    piece: &[u8],
    most: Option<u64>,
) -> Result<u64> {
    let published = object(root, project, &file.digest);
    if published.is_file() {
        return Ok(file.bytes);
    }

    files::private_directory(&root.datasets_of(project).objects())?;
    let path = partial(root, project, &file.digest);
    let mut partial = File::options()
        .append(true)
        .create(true)
        .mode(0o600)
        .open(&path)?;
    // A piece that is sent again waits for the first to be written.
    partial.lock()?;
    if published.is_file() {
        return Ok(file.bytes);
    }

    let held = partial.metadata()?.len();
    if held != file.offset {
        // The sender goes on from what is here.
        return Ok(held);
    }

    let added = len_u64(piece.len());
    let now = held + added;
    if now > file.bytes {
        return Err(Error::invalid("a piece runs past the end of its file"));
    }

    let objects = root.datasets_of(project).objects();
    if added > 0 {
        if let Some(most) = most
            && size(&objects)?.saturating_add(added) > most
        {
            return Err(Error::quota_exceeded(
                "the project has too many files that no version of a dataset names; those of old uploads go after a day",
            ));
        }

        if capsid_host::available_disk_bytes(&objects)? < MIN_FREE_BYTES.saturating_add(added) {
            return Err(Error::quota_exceeded("the host has no room for the file"));
        }
    }

    partial.write_all(piece)?;
    if now < file.bytes {
        return Ok(now);
    }

    partial.sync_all()?;
    drop(partial);
    if ContentDigest::read(File::open(&path)?)? != file.digest {
        fs::remove_file(&path)?;
        return Err(Error::invalid(
            "a file differs from its digest; send it again",
        ));
    }

    publish(&path, &published)?;
    Ok(file.bytes)
}

// Moves a complete copy of a file into place, read-only, where nothing changes it again.
pub(crate) fn publish(path: &Path, stored: &Path) -> Result<()> {
    fs::set_permissions(path, fs::Permissions::from_mode(READ_ONLY))?;
    Ok(capsid_host::rename_durable(path, stored)?)
}

fn read_piece(path: &Path, offset: u64, limit: usize) -> Result<Vec<u8>> {
    let mut file = File::open(path).map_err(absent)?;
    file.seek(SeekFrom::Start(offset))?;
    let mut bytes = Vec::with_capacity(limit);
    file.take(len_u64(limit)).read_to_end(&mut bytes)?;
    Ok(bytes)
}

pub(crate) fn read_manifest(root: &StateRoot, key: &Key) -> Result<Vec<u8>> {
    fs::read(manifest_path(root, key)).map_err(absent)
}

// One file of a version that this host holds, to read whole.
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

// A piece of the manifest, or of one of the version's files.
pub fn read(
    root: &StateRoot,
    key: &Key,
    file: Option<&ContentDigest>,
    offset: u64,
    limit: usize,
) -> Result<Vec<u8>> {
    match file {
        Some(digest) => read_piece(&object(root, key.project, digest), offset, limit),
        None => read_piece(&manifest_path(root, key), offset, limit),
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
    files::private_directory(&root.datasets_of(project).objects())?;
    for file in missing(root, project, &scanned.manifest)? {
        let source = scanned
            .sources
            .get(&file.digest)
            .ok_or_else(|| Error::internal("a scanned file has no source"))?;
        let path = partial(root, project, &file.digest);
        // The kernel shares the blocks where the filesystem can.
        let copied = fs::copy(source, &path).and_then(|_| File::open(&path)?.sync_all());
        if let Err(error) = copied {
            fs::remove_file(&path).ignore_not_found()?;
            return Err(error.into());
        }

        if ContentDigest::read(File::open(&path)?)? != file.digest {
            fs::remove_file(&path)?;
            return Err(Error::conflict("a file changed while it was read"));
        }

        publish(&path, &object(root, project, &file.digest))?;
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
            if object(root, key.project, &file.digest).is_file() {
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
// files are links to the stored ones and take no room.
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
    for (name, entry) in &manifest.entries {
        lay_out(root, key.project, &staging.path().join(name), entry)?;
    }

    readable(staging.path(), &manifest)?;
    staging.persist(&tree)?;
    capsid_host::sync_directory(key.directory(root).trees())?;
    Ok(tree)
}

fn lay_out(root: &StateRoot, project: ProjectId, path: &Path, entry: &Entry) -> Result<()> {
    match entry {
        Entry::Directory => fs::create_dir(path)?,
        Entry::Link { target } => symlink(target, path)?,
        Entry::File {
            digest,
            executable: true,
            ..
        } => {
            let copy = executable(root, project, digest);
            if !copy.is_file() {
                let staging = Scratch::new(copy.with_extension(format!("{}.tmp", process::id())));
                fs::copy(object(root, project, digest), staging.path())?;
                fs::set_permissions(
                    staging.path(),
                    fs::Permissions::from_mode(READ_ONLY_EXECUTABLE),
                )?;
                staging.persist(&copy)?;
            }

            fs::hard_link(copy, path)?;
        }
        Entry::File { digest, .. } => fs::hard_link(object(root, project, digest), path)?,
    }
    Ok(())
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
