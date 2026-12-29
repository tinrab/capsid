use std::{
    collections::BTreeSet,
    fs::{self, File, FileTimes},
    io::{self, ErrorKind, Write},
    os::unix::fs::OpenOptionsExt,
    path::PathBuf,
    time::{Duration, SystemTime},
};

use capsid_core::{IgnoreNotFound, diagnostic, files, len_u64};
use capsid_error::{Error, Result};
use capsid_host::{BucketsDir, Entries, StateRoot};
use capsid_model::{
    ProjectId, UploadId,
    bucket::{HeldBlob, MAX_UPLOADS, Piece},
};
use capsid_protocol::{ContentDigest, HexDigest};

use crate::pieces::{Incoming, Pieces, ensure_room, read_piece};

// A blob or an upload that nothing names goes once it is this old: a write
// that reused it, or an upload still going on, touched it within the day.
pub const SWEEP_GRACE: Duration = Duration::from_hours(24);

// How long a damaged copy stays for whoever wants to save what is left of it.
const DAMAGED_GRACE: Duration = Duration::from_hours(30 * 24);

// The blobs of one project on a worker, and those on their way in.
pub struct Blobs {
    directory: BucketsDir,

    pieces: Pieces,
}

impl Blobs {
    pub fn of(root: &StateRoot, project: ProjectId) -> Self {
        let directory = root.buckets_of(project);
        Self {
            pieces: Pieces::new(directory.blobs()),
            directory,
        }
    }

    pub fn path(&self, digest: &ContentDigest) -> PathBuf {
        self.pieces.path(digest)
    }

    fn upload(&self, upload: UploadId) -> PathBuf {
        self.directory.uploads().join(upload.to_string())
    }

    pub fn holds(&self, digest: &ContentDigest) -> bool {
        self.pieces.holds(digest)
    }

    // How much of the blob a sender of pieces under its digest finds here.
    pub fn held(&self, digest: &ContentDigest, bytes: u64) -> Result<u64> {
        self.pieces.held(digest, bytes)
    }

    // Adds a piece of a blob and returns how much of it is here now.
    pub fn receive(&self, piece: &Piece, data: &[u8]) -> Result<u64> {
        let file = Incoming {
            digest: &piece.digest,
            bytes: piece.bytes,
            offset: piece.offset,
        };
        self.pieces.receive(file, data, |_| Ok(()))
    }

    // Appends to an upload whose digest is known only at its end, and returns
    // how long it is now. `most` bounds the upload. The first piece starts it,
    // while the project has fewer than `MAX_UPLOADS` of them here.
    pub fn append(&self, upload: UploadId, offset: u64, data: &[u8], most: u64) -> Result<u64> {
        let path = self.upload(upload);
        if offset == 0 && !path.try_exists()? {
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

        ensure_room(&self.directory, added)?;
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
            self.pieces.publish(&path, &digest)?;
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

        files::private_directory(&self.directory.uploads())?;
        ensure_room(&self.directory, total)?;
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
    // `false` when the blob is not here, or the sweep or a check took it
    // meanwhile.
    pub fn touch(&self, digest: &ContentDigest) -> Result<bool> {
        let Some(file) = File::open(self.path(digest)).ignore_not_found()? else {
            return Ok(false);
        };
        file.lock()?;
        if !self.holds(digest) {
            return Ok(false);
        }

        // Its owner may set the times of a read-only file.
        file.set_times(FileTimes::new().set_modified(SystemTime::now()))?;
        Ok(true)
    }

    // A piece of a stored blob.
    pub fn read(&self, digest: &ContentDigest, offset: u64, limit: usize) -> Result<Vec<u8>> {
        let file = File::open(self.path(digest)).map_err(|error| absent(digest, error))?;
        read_piece(file, offset, limit)
    }

    fn damaged(&self, digest: &ContentDigest) -> PathBuf {
        self.directory.damaged().join(digest.hex())
    }

    // Whether a blob is here with the content that its digest names. One that
    // has changed, or that the disk can't read, moves out of the way of a new
    // copy, and the path of what is left of it is in the log.
    pub fn check(&self, digest: &ContentDigest) -> Result<bool> {
        let path = self.path(digest);
        let Some(file) = File::open(&path).ignore_not_found()? else {
            return Ok(false);
        };
        if ContentDigest::read(&file).is_ok_and(|found| found == *digest) {
            return Ok(true);
        }

        let damaged = self.damaged(digest);
        files::private_directory(&self.directory.damaged())?;
        file.lock()?;
        capsid_host::rename_durable(&path, &damaged)?;
        file.set_times(FileTimes::new().set_modified(SystemTime::now()))?;
        diagnostic::error!(
            "a copy of an object is damaged; what is left of it is at {}",
            damaged.display()
        );
        Ok(false)
    }

    // Deletes what a check left of a damaged copy.
    pub fn discard_damaged(&self, digest: &ContentDigest) -> Result<()> {
        fs::remove_file(self.damaged(digest)).ignore_not_found()?;
        Ok(())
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

// The projects that have blobs on this worker.
fn projects(root: &StateRoot) -> Result<Vec<ProjectId>> {
    Ok(
        capsid_host::named_entries::<ProjectId>(&root.buckets(), Entries::Skip)?
            .into_iter()
            .map(|(project, _)| project)
            .collect(),
    )
}

// The blobs here that are older than `grace`, which the sweep asks the
// leader about.
pub fn stale(root: &StateRoot, grace: Duration) -> Result<Vec<HeldBlob>> {
    let mut stale = Vec::new();
    for project in projects(root)? {
        let blobs = root.buckets_of(project).blobs();
        for (HexDigest(digest), path) in capsid_host::named_entries(&blobs, Entries::Skip)? {
            if capsid_host::older_than(&path, grace)? {
                stale.push(HeldBlob { project, digest });
            }
        }
    }
    Ok(stale)
}

// Removes the blobs in `dropped`, the pieces of copies, and uploads that were
// given up, once each is older than `grace`, and damaged copies after theirs.
// A blob is checked and removed under its lock, which a write that reuses it
// takes to touch it.
pub fn sweep(root: &StateRoot, dropped: &BTreeSet<HeldBlob>, grace: Duration) -> Result<()> {
    let before = SystemTime::now() - grace;
    for project in projects(root)? {
        let blobs = Blobs::of(root, project);
        for directory in [blobs.directory.blobs(), blobs.directory.uploads()] {
            for path in capsid_host::sorted_entries(&directory)? {
                let digest = capsid_host::parsed_name::<HexDigest>(&path);
                if digest.is_some_and(|HexDigest(digest)| {
                    !dropped.contains(&HeldBlob { project, digest })
                }) {
                    continue;
                }

                let Some(file) = File::open(&path).ignore_not_found()? else {
                    continue;
                };
                file.lock()?;
                if file.metadata()?.modified()? < before {
                    fs::remove_file(&path).ignore_not_found()?;
                }
            }
        }

        for path in capsid_host::sorted_entries(&blobs.directory.damaged())? {
            if capsid_host::older_than(&path, DAMAGED_GRACE)? {
                fs::remove_file(&path).ignore_not_found()?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
