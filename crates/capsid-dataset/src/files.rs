use std::{
    collections::BTreeSet,
    fs::{self, File, FileTimes},
    future::Future,
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
    process,
    time::SystemTime,
};

use capsid_artifact::{Incoming, Pieces, Versions, read_piece};
use capsid_core::{IgnoreNotFound, Scratch, files, len_u64};
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, allocated_in};
use capsid_model::{
    ProjectId, RequestId,
    dataset::{Entry, Manifest, Missing},
};
use capsid_protocol::ContentDigest;
use tokio::task;

use crate::{Key, scan::Scanned};

// Programs see these modes in the versions that they mount.
const REGULAR: u32 = 0o644;

const EXECUTABLE: u32 = 0o755;

// The datasets of a project on this host.
pub fn versions(root: &StateRoot, project: ProjectId) -> Versions<Manifest> {
    let directory = root.datasets_of(project);
    let objects = Pieces::new(directory.objects()).with_mode(REGULAR);
    Versions::new(root, objects, directory.manifests())
}

pub(crate) fn object(root: &StateRoot, project: ProjectId, digest: &ContentDigest) -> PathBuf {
    versions(root, project).objects().path(digest)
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
pub fn missing(root: &StateRoot, project: ProjectId, manifest: &Manifest) -> Result<Vec<Missing>> {
    versions(root, project).missing(manifest)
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
    let versions = versions(root, project);
    versions.objects().receive(Incoming::from(file), piece, |added| {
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
    versions(root, key.project).read_manifest(&key.manifest)
}

// One file that a version this host holds lists.
pub fn open(root: &StateRoot, key: &Key, file: &ContentDigest) -> Result<File> {
    let versions = versions(root, key.project);
    let manifest = versions.listing(&key.manifest)?;
    let listed = manifest
        .entries
        .values()
        .any(|entry| matches!(entry, Entry::File { digest, .. } if digest == file));
    if !listed {
        return Err(Error::not_found(format!("the version has no file {file}")));
    }
    versions.open(file)
}

// Where the file at `path` of the version is, for as long as the version stays.
pub fn stored_path(root: &StateRoot, key: &Key, path: &str) -> Result<PathBuf> {
    let manifest = versions(root, key.project).listing(&key.manifest)?;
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
        None => versions(root, key.project).read(&key.manifest, None, offset, limit),
    }
}

// Whether this host has the version with all its files.
pub fn holds(root: &StateRoot, key: &Key) -> bool {
    versions(root, key.project).holds(&key.manifest)
}

// Stores the manifest once every file it names is here.
pub fn store_manifest(root: &StateRoot, project: ProjectId, manifest: &Manifest) -> Result<Key> {
    Ok(Key {
        project,
        manifest: versions(root, project).store(manifest)?,
    })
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

        versions(root, project)
            .objects()
            .publish(copy.path(), &file.digest)?;
    }
    store_manifest(root, project, &scanned.manifest)
}

// Copies a version from a holder. `request` reads the manifest without a digest,
// or a file from an offset.
pub async fn fetch<F, R>(root: &StateRoot, key: &Key, request: F) -> Result<()>
where
    F: FnMut(Option<ContentDigest>, u64) -> R,
    R: Future<Output = Result<Vec<u8>>>,
{
    versions(root, key.project)
        .fetch(&key.manifest, request)
        .await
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
    let versions = versions(root, key.project);
    let manifest = versions.received(&key.manifest)?;
    versions.store(&manifest)?;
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

    let manifest = versions(root, key.project).listing(&key.manifest)?;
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
