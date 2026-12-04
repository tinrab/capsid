pub(crate) mod checkpoint;
pub(crate) mod volume;

use std::{
    fs::{self, OpenOptions},
    future::Future,
    io::Write as _,
    os::unix::fs::{FileExt as _, OpenOptionsExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
};

use capsid_host::IgnoreNotFound;
use capsid_model::checkpoint::Artifact;
use serde::{Deserialize, Serialize};

use crate::{
    error::{Error, Result},
    supervisor::checkpoint::{open_file, verify_artifact},
};

// A reply is a marker byte and its extent, within the 1 MiB that the cluster
// artifact route allows a response (dispatch::CHUNK_BYTES).
pub(crate) const EXTENT_BYTES: usize = 1024 * 1024 - 1;

const DATA: u8 = 0;

const HOLE: u8 = 1;

// What a transfer request reads: the manifest that names the files, or one
// extent of a named file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Part {
    Manifest,

    File { name: String },
}

// Answers a request at offset with one data extent of at most EXTENT_BYTES,
// or with the length of the hole there, so a sparse file travels as its data.
pub(crate) fn read_extent(path: &Path, offset: u64) -> Result<Vec<u8>> {
    let file = open_file(path)?;
    let size = file.metadata()?.len();
    if offset >= size {
        return Err(Error::invalid(
            "transfer offset is past the end of its file",
        ));
    }

    let data = match rustix::fs::seek(&file, rustix::fs::SeekFrom::Data(offset)) {
        Ok(data) => data.min(size),
        Err(rustix::io::Errno::NXIO) => size,
        Err(error) => return Err(std::io::Error::from(error).into()),
    };
    if data > offset {
        let mut reply = vec![HOLE];
        reply.extend_from_slice(&(data - offset).to_le_bytes());
        return Ok(reply);
    }

    let end = rustix::fs::seek(&file, rustix::fs::SeekFrom::Hole(offset))
        .map_err(std::io::Error::from)?
        .min(size)
        .min(offset + EXTENT_BYTES as u64);
    let mut reply = vec![DATA; 1 + usize::try_from(end - offset)?];
    file.read_exact_at(&mut reply[1..], offset)?;
    Ok(reply)
}

// The offset after a reply from read_extent, and the data it carries.
pub(crate) fn advance(offset: u64, size: u64, reply: &[u8]) -> Result<(u64, Option<&[u8]>)> {
    let (next, data) = match reply.split_first() {
        Some((&DATA, data)) if !data.is_empty() && data.len() <= EXTENT_BYTES => {
            (offset + data.len() as u64, Some(data))
        }
        Some((&HOLE, length)) => {
            let length = u64::from_le_bytes(
                length
                    .try_into()
                    .map_err(|_| Error::invalid("invalid transfer hole reply"))?,
            );
            if length == 0 {
                return Err(Error::invalid("invalid transfer hole reply"));
            }
            (offset.saturating_add(length), None)
        }
        _ => return Err(Error::invalid("invalid transfer reply")),
    };
    if next > size {
        return Err(Error::invalid(
            "transfer reply runs past the end of its file",
        ));
    }
    Ok((next, data))
}

// Files received into a staging directory, published under their final name
// only once each matches its expected size and digest.
pub(crate) struct Staging {
    directory: PathBuf,
    files: Vec<(String, Artifact)>,
}

impl Staging {
    pub(crate) fn create(directory: PathBuf, files: Vec<(String, Artifact)>) -> Result<Self> {
        if let Some(parent) = directory.parent() {
            capsid_host::private_directory(parent)?;
        }

        fs::remove_dir_all(&directory).ignore_not_found()?;
        capsid_host::private_directory(&directory)?;
        for (name, artifact) in &files {
            let file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(directory.join(name))?;
            file.set_len(artifact.size_bytes)?;
        }
        Ok(Self { directory, files })
    }

    // Continues a transfer whose steps arrive as separate requests.
    pub(crate) fn open(directory: PathBuf, files: Vec<(String, Artifact)>) -> Result<Self> {
        if !directory.is_dir() {
            return Err(Error::conflict(
                "transfer staging is missing; begin the transfer again",
            ));
        }
        Ok(Self { directory, files })
    }

    pub(crate) fn files(&self) -> &[(String, Artifact)] {
        &self.files
    }

    // Applies one reply from read_extent and returns the next offset.
    pub(crate) fn write(&self, name: &str, offset: u64, reply: &[u8]) -> Result<u64> {
        let size = self
            .files
            .iter()
            .find(|(file, _)| file == name)
            .map(|(_, artifact)| artifact.size_bytes)
            .ok_or_else(|| Error::invalid("transfer names a file outside its manifest"))?;
        let (next, data) = advance(offset, size, reply)?;
        if let Some(data) = data {
            OpenOptions::new()
                .write(true)
                .open(self.directory.join(name))?
                .write_all_at(data, offset)?;
        }
        Ok(next)
    }

    pub(crate) fn publish(self, target: &Path, extras: &[(&str, &[u8])]) -> Result<()> {
        for (name, artifact) in &self.files {
            let path = self.directory.join(name);
            OpenOptions::new().write(true).open(&path)?.sync_all()?;
            verify_artifact(artifact, &path)
                .map_err(|_| Error::invalid("transferred file does not match its manifest"))?;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o400))?;
        }

        for (name, bytes) in extras {
            capsid_host::atomic_write(&self.directory.join(name), |file| file.write_all(bytes))?;
        }

        capsid_host::sync_directory(&self.directory)?;
        if target.try_exists()? {
            fs::remove_dir_all(&self.directory)?;
            return Ok(());
        }

        fs::rename(&self.directory, target)?;
        capsid_host::sync_parent(target)?;
        Ok(())
    }
}

// One step of an upload from the host that made the files to a controller.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Step {
    Begin {
        #[serde(with = "capsid_protocol::encoding")]
        manifest: Vec<u8>,
    },

    Extent {
        name: String,
        offset: u64,
        #[serde(with = "capsid_protocol::encoding")]
        reply: Vec<u8>,
    },

    Finish,

    // The sender could not make the files; the receiver records why.
    Fail {
        reason: String,
    },
}

const MANIFEST: &str = "manifest.json";

// Sends a manifest and the files under folder that it names, one step per
// request; send answers whether the receiver holds the whole copy.
pub(crate) async fn upload<F, Fut>(
    folder: &Path,
    manifest: Vec<u8>,
    files: Vec<(String, Artifact)>,
    mut send: F,
) -> Result<()>
where
    F: FnMut(Step) -> Fut,
    Fut: Future<Output = Result<bool>>,
{
    if send(Step::Begin { manifest }).await? {
        return Ok(());
    }

    for (name, artifact) in files {
        let mut offset = 0;
        while offset < artifact.size_bytes {
            let reply = tokio::task::block_in_place(|| read_extent(&folder.join(&name), offset))?;
            let (next, _) = advance(offset, artifact.size_bytes, &reply)?;
            send(Step::Extent {
                name: name.clone(),
                offset,
                reply,
            })
            .await?;
            offset = next;
        }
    }

    if send(Step::Finish).await? {
        return Ok(());
    }
    Err(Error::internal("the receiver did not publish the upload"))
}

// Applies one upload step to staging and returns the manifest once the files
// are published at target. files checks a manifest and names its files.
pub(crate) fn receive(
    staging: PathBuf,
    target: &Path,
    step: Step,
    files: impl Fn(&[u8]) -> Result<Vec<(String, Artifact)>>,
) -> Result<Option<Vec<u8>>> {
    let staged = || -> Result<(Vec<u8>, Staging)> {
        let bytes = fs::read(staging.join(MANIFEST))
            .map_err(|_| Error::conflict("upload has no manifest; begin the upload again"))?;
        let named = files(&bytes)?;
        Ok((bytes, Staging::open(staging.clone(), named)?))
    };
    match step {
        Step::Begin { manifest } => {
            Staging::create(staging.clone(), files(&manifest)?)?;
            capsid_host::atomic_write(&staging.join(MANIFEST), |file| file.write_all(&manifest))?;
            Ok(None)
        }
        Step::Extent {
            name,
            offset,
            reply,
        } => {
            staged()?.1.write(&name, offset, &reply)?;
            Ok(None)
        }
        Step::Finish => {
            let (bytes, staging) = staged()?;
            staging.publish(target, &[])?;
            Ok(Some(bytes))
        }
        Step::Fail { reason } => Err(Error::invalid(format!("the sender failed: {reason}"))),
    }
}

// Fetches every file of the staging in order, one extent per request.
pub(crate) async fn pull<F, Fut>(staging: &Staging, mut fetch: F) -> Result<()>
where
    F: FnMut(Part, u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>>>,
{
    for (name, artifact) in staging.files().to_vec() {
        let mut offset = 0;
        while offset < artifact.size_bytes {
            let reply = fetch(Part::File { name: name.clone() }, offset).await?;
            offset = tokio::task::block_in_place(|| staging.write(&name, offset, &reply))?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
