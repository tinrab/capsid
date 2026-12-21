use std::{
    collections::BTreeSet,
    fs::{self, File, FileTimes},
    io::{self, ErrorKind, Read, Seek, SeekFrom, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use capsid_core::{IgnoreNotFound, files, len_u64, units::GIB};
use capsid_error::{Error, Result};
use capsid_host::{BucketsDir, StateRoot};
use capsid_model::{
    ProjectId, UploadId,
    bucket::{MAX_UPLOADS, Piece},
};
use capsid_protocol::ContentDigest;

// Uploads leave this much of the disk to everything else.
const MIN_FREE_BYTES: u64 = GIB;

const READ_ONLY: u32 = 0o444;

const PARTIAL: &str = "partial";

// A blob or an upload that nothing names goes once it is this old: a write
// that reused it, or an upload still going on, touched it within the day.
pub const GRACE: Duration = Duration::from_hours(24);

// The blobs of one project on a worker, and those on their way in.
pub struct Blobs {
    directory: BucketsDir,
}

impl Blobs {
    pub fn of(root: &StateRoot, project: ProjectId) -> Self {
        Self {
            directory: root.buckets_of(project),
        }
    }

    pub fn path(&self, digest: &ContentDigest) -> PathBuf {
        self.directory.blobs().join(digest.hex())
    }

    // What an interrupted copy of a blob left, which the next one goes on from.
    fn partial(&self, digest: &ContentDigest) -> PathBuf {
        self.directory
            .blobs()
            .join(format!("{}.{PARTIAL}", digest.hex()))
    }

    fn upload(&self, upload: UploadId) -> PathBuf {
        self.directory.uploads().join(upload.to_string())
    }

    pub fn holds(&self, digest: &ContentDigest) -> bool {
        self.path(digest).is_file()
    }

    // How much of the blob a sender of pieces under its digest finds here.
    pub fn held(&self, digest: &ContentDigest, bytes: u64) -> Result<u64> {
        if self.holds(digest) {
            return Ok(bytes);
        }

        let metadata = fs::metadata(self.partial(digest)).ignore_not_found()?;
        Ok(metadata.map_or(0, |metadata| metadata.len()).min(bytes))
    }

    // Adds a piece of a blob and returns how much of it is here now. The blob
    // counts once it is complete and its content matches its digest.
    pub fn receive(&self, piece: &Piece, data: &[u8]) -> Result<u64> {
        if self.holds(&piece.digest) {
            return Ok(piece.bytes);
        }

        files::private_directory(&self.directory.blobs())?;
        let path = self.partial(&piece.digest);
        let mut partial = File::options()
            .append(true)
            .create(true)
            .mode(0o600)
            .open(&path)?;
        // A piece that is sent again waits for the first to be written.
        partial.lock()?;
        if self.holds(&piece.digest) {
            return Ok(piece.bytes);
        }

        let held = partial.metadata()?.len();
        if held != piece.offset {
            return Ok(held);
        }

        let added = len_u64(data.len());
        let now = held + added;
        if now > piece.bytes {
            return Err(Error::invalid("a piece runs past the end of its blob"));
        }

        self.room(added)?;
        partial.write_all(data)?;
        if now < piece.bytes {
            return Ok(now);
        }

        partial.sync_all()?;
        drop(partial);
        if ContentDigest::read(File::open(&path)?)? != piece.digest {
            fs::remove_file(&path)?;
            return Err(Error::invalid(
                "an object differs from its digest; send it again",
            ));
        }

        publish(&path, &self.path(&piece.digest))?;
        Ok(piece.bytes)
    }

    fn room(&self, added: u64) -> Result<()> {
        if added > 0
            && capsid_host::available_disk_bytes(&self.directory)?
                < MIN_FREE_BYTES.saturating_add(added)
        {
            return Err(Error::storage_full("the worker has no room for the object"));
        }
        Ok(())
    }

    // Appends to an upload whose digest is known only at its end, and returns
    // how long it is now. `most` bounds the upload. The first piece starts it,
    // while the project has fewer than `MAX_UPLOADS` of them here.
    pub fn append(&self, upload: UploadId, offset: u64, data: &[u8], most: u64) -> Result<u64> {
        let path = self.upload(upload);
        if offset == 0 && !path.exists() {
            files::private_directory(&self.directory.uploads())?;
            if self.uploads()? >= MAX_UPLOADS {
                return Err(Error::quota_exceeded(format!(
                    "a project has at most {MAX_UPLOADS} unfinished uploads; those given up go after a day"
                )));
            }
        }

        let mut file = File::options()
            .append(true)
            .create(offset == 0)
            .mode(0o600)
            .open(&path)
            .map_err(|error| lost_upload(upload, error))?;
        file.lock()?;
        let held = file.metadata()?.len();
        if held != offset {
            return Err(Error::conflict(format!(
                "upload {upload} has {held} bytes, not {offset}"
            )));
        }

        let added = len_u64(data.len());
        if held + added > most {
            fs::remove_file(&path).ignore_not_found()?;
            return Err(Error::quota_exceeded(format!(
                "an object has at most {most} bytes here"
            )));
        }

        self.room(added)?;
        file.write_all(data)?;
        Ok(held + added)
    }

    // Ends an upload: its content becomes the blob of its digest.
    pub fn finish(&self, upload: UploadId) -> Result<(ContentDigest, u64)> {
        let path = self.upload(upload);
        let file = File::open(&path).map_err(|error| lost_upload(upload, error))?;
        file.lock()?;
        file.sync_all()?;
        let bytes = file.metadata()?.len();
        let digest = ContentDigest::read(&file)?;
        drop(file);
        files::private_directory(&self.directory.blobs())?;
        if self.touch(&digest)? {
            fs::remove_file(&path)?;
        } else {
            publish(&path, &self.path(&digest))?;
        }
        Ok((digest, bytes))
    }

    // Joins blobs, such as the parts of a multipart upload, into one, in the
    // order given.
    pub fn join(
        &self,
        upload: UploadId,
        parts: &[ContentDigest],
        most: u64,
    ) -> Result<(ContentDigest, u64)> {
        let mut total = 0_u64;
        for part in parts {
            let bytes = fs::metadata(self.path(part))
                .map_err(|error| absent(part, error))?
                .len();
            total = total.saturating_add(bytes);
        }

        if total > most {
            return Err(Error::quota_exceeded(format!(
                "an object has at most {most} bytes here"
            )));
        }

        self.room(total)?;
        files::private_directory(&self.directory.uploads())?;
        let path = self.upload(upload);
        let mut joined = File::options()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)?;
        for part in parts {
            let mut source = File::open(self.path(part)).map_err(|error| absent(part, error))?;
            io::copy(&mut source, &mut joined)?;
        }

        drop(joined);
        self.finish(upload)
    }

    pub fn discard(&self, upload: UploadId) -> Result<()> {
        fs::remove_file(self.upload(upload)).ignore_not_found()?;
        Ok(())
    }

    // Marks a blob as used now, so that the sweep keeps it for another day.
    // `false` when the blob is not here, or the sweep took it meanwhile.
    pub fn touch(&self, digest: &ContentDigest) -> Result<bool> {
        let Some(file) = File::open(self.path(digest)).ignore_not_found()? else {
            return Ok(false);
        };
        file.lock()?;
        if file.metadata()?.nlink() == 0 {
            return Ok(false);
        }

        // Its owner may set the times of a read-only file.
        file.set_times(FileTimes::new().set_modified(SystemTime::now()))?;
        Ok(true)
    }

    // A piece of a stored blob.
    pub fn read(&self, digest: &ContentDigest, offset: u64, limit: usize) -> Result<Vec<u8>> {
        let mut file = File::open(self.path(digest)).map_err(|error| absent(digest, error))?;
        file.seek(SeekFrom::Start(offset))?;
        let mut bytes = Vec::with_capacity(limit);
        file.take(len_u64(limit)).read_to_end(&mut bytes)?;
        Ok(bytes)
    }

    fn uploads(&self) -> Result<usize> {
        let Some(entries) = fs::read_dir(self.directory.uploads()).ignore_not_found()? else {
            return Ok(0);
        };
        Ok(entries.count())
    }
}

fn absent(digest: &ContentDigest, error: io::Error) -> Error {
    if error.kind() == ErrorKind::NotFound {
        Error::not_found(format!("blob {digest} is not on this worker"))
    } else {
        error.into()
    }
}

fn lost_upload(upload: UploadId, error: io::Error) -> Error {
    if error.kind() == ErrorKind::NotFound {
        Error::not_found(format!(
            "upload {upload} is not on this worker; start it again"
        ))
    } else {
        error.into()
    }
}

// Moves a complete blob into place, read-only, where nothing changes it again.
fn publish(path: &Path, stored: &Path) -> Result<()> {
    fs::set_permissions(path, fs::Permissions::from_mode(READ_ONLY))?;
    Ok(capsid_host::rename_durable(path, stored)?)
}

// The projects that have blobs on this worker.
fn projects(root: &StateRoot) -> Result<Vec<ProjectId>> {
    let Some(entries) = fs::read_dir(root.buckets()).ignore_not_found()? else {
        return Ok(Vec::new());
    };
    let mut projects = Vec::new();
    for entry in entries {
        if let Some(project) = entry?
            .file_name()
            .to_str()
            .and_then(|name| name.parse().ok())
        {
            projects.push(project);
        }
    }
    Ok(projects)
}

// The blobs here that are older than `grace`, which the sweep asks the
// leader about.
pub fn stale(root: &StateRoot, grace: Duration) -> Result<Vec<(ProjectId, ContentDigest)>> {
    let before = SystemTime::now() - grace;
    let mut stale = Vec::new();
    for project in projects(root)? {
        let blobs = Blobs::of(root, project);
        let Some(entries) = fs::read_dir(blobs.directory.blobs()).ignore_not_found()? else {
            continue;
        };
        for entry in entries {
            let entry = entry?;
            let Some(digest) = entry
                .file_name()
                .to_str()
                .and_then(|name| ContentDigest::from_hex(name).ok())
            else {
                continue;
            };
            if entry.metadata()?.modified()? < before {
                stale.push((project, digest));
            }
        }
    }
    Ok(stale)
}

// Removes the blobs in `dropped`, the pieces of copies, and uploads that were
// given up, once each is older than `grace`. A blob is checked and removed
// under its lock, which a write that reuses it takes to touch it.
pub fn sweep(
    root: &StateRoot,
    dropped: &BTreeSet<(ProjectId, ContentDigest)>,
    grace: Duration,
) -> Result<()> {
    let before = SystemTime::now() - grace;
    for project in projects(root)? {
        let blobs = Blobs::of(root, project);
        for directory in [blobs.directory.blobs(), blobs.directory.uploads()] {
            let Some(entries) = fs::read_dir(&directory).ignore_not_found()? else {
                continue;
            };
            for entry in entries {
                let entry = entry?;
                let digest = entry
                    .file_name()
                    .to_str()
                    .and_then(|name| ContentDigest::from_hex(name).ok());
                if digest.is_some_and(|digest| !dropped.contains(&(project, digest))) {
                    continue;
                }

                let Some(file) = File::open(entry.path()).ignore_not_found()? else {
                    continue;
                };
                file.lock()?;
                if file.metadata()?.modified()? < before {
                    fs::remove_file(entry.path()).ignore_not_found()?;
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
