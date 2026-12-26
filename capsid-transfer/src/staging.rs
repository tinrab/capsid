use std::{
    ffi::OsString,
    fs::{self, File, OpenOptions},
    future::Future,
    io::{self, Write},
    ops::Range,
    os::unix::fs::{FileExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

use capsid_core::{IgnoreNotFound, files, len_u64, named_enum};
use capsid_error::{Error, Result};
use capsid_host::secret::{PREFIX_LEN, header_bytes, share_pieces};
use capsid_model::checkpoint::Artifact;
use serde::{Deserialize, Serialize};
use tokio::task;

use crate::{
    extent::{Extent, Part},
    files::{open_file, verify_artifact},
    folder::Contents,
};

named_enum! {
    // Why a staging directory exists; a sweep removes the ones a failed
    // transfer left behind.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum StagingPurpose {
        // A controller receives an upload.
        Receive = "receive",
        // A host fetches a copy from another.
        Fetch = "fetch",
        // A host copies its own data before uploading it.
        Capture = "capture",
        // A host copies a volume it is given into a new one.
        Import = "import",
    }
}

// The hidden staging directory beside the published folder `target`.
pub fn staging_path(target: &Path, purpose: StagingPurpose) -> PathBuf {
    let mut name = OsString::from(".");
    name.push(target.file_name().unwrap_or_default());
    name.push(format!(".{purpose}"));
    target.with_file_name(name)
}

// Files received into a staging directory, published under their final name
// only once each matches its expected size and digest.
pub struct Staging {
    directory: PathBuf,

    files: Vec<(String, Artifact)>,

    contents: Contents,
}

impl Staging {
    pub fn create(
        directory: PathBuf,
        files: Vec<(String, Artifact)>,
        contents: Contents,
    ) -> Result<Self> {
        if let Some(parent) = directory.parent() {
            files::private_directory(parent)?;
        }

        fs::remove_dir_all(&directory).ignore_not_found()?;
        files::private_directory(&directory)?;
        for (name, artifact) in &files {
            let file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(directory.join(name))?;
            file.set_len(artifact.size_bytes)?;
        }
        Ok(Self {
            directory,
            files,
            contents,
        })
    }

    // Continues a transfer whose steps arrive as separate requests.
    pub(crate) fn open(
        directory: PathBuf,
        files: Vec<(String, Artifact)>,
        contents: Contents,
    ) -> Result<Self> {
        if !directory.is_dir() {
            return Err(Error::conflict(
                "transfer staging is missing; begin the transfer again",
            ));
        }
        Ok(Self {
            directory,
            files,
            contents,
        })
    }

    pub fn directory(&self) -> &Path {
        &self.directory
    }

    pub fn files(&self) -> &[(String, Artifact)] {
        &self.files
    }

    // Applies one reply from read_extent and returns the next offset.
    pub fn write(&self, name: &str, offset: u64, reply: &[u8]) -> Result<u64> {
        let size = self
            .files
            .iter()
            .find(|(file, _)| file == name)
            .map(|(_, artifact)| artifact.size_bytes)
            .ok_or_else(|| Error::invalid("transfer names a file outside its manifest"))?;
        let extent = Extent::parse(offset, size, reply)?;
        let file = self.open_file(name)?;
        for (offset, data) in extent.data {
            file.write_all_at(data, offset)?;
        }
        Ok(extent.next)
    }

    fn open_file(&self, name: &str) -> io::Result<File> {
        File::options()
            .read(true)
            .write(true)
            .open(self.directory.join(name))
    }

    // How many bytes of the sealed file `name` come before its pieces, once its
    // prefix is here.
    pub fn sealed_header(&self, name: &str) -> Result<u64> {
        let mut prefix = [0; PREFIX_LEN];
        self.open_file(name)?.read_exact_at(&mut prefix, 0)?;
        Ok(header_bytes(&prefix)?)
    }

    pub fn publish(self, target: &Path, extras: &[(&str, &[u8])]) -> Result<()> {
        for (name, artifact) in &self.files {
            let path = self.directory.join(name);
            OpenOptions::new().write(true).open(&path)?.sync_all()?;
            verify_artifact(artifact, &path, self.contents)?;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o400))?;
        }

        for (name, bytes) in extras {
            files::atomic_write(&self.directory.join(name), |file| file.write_all(bytes))?;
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

// Fetches every file of the staging in order, one extent per request, except for
// what the folder `earlier` has of it.
pub(crate) async fn pull<F, Fut>(
    staging: &Staging,
    earlier: Option<&Path>,
    mut fetch: F,
) -> Result<()>
where
    F: FnMut(Part, u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>>>,
{
    for (name, artifact) in staging.files() {
        let shared = match earlier {
            Some(earlier) => {
                task::block_in_place(|| open_file(&earlier.join(name)).ignore_not_found())?
            }
            None => None,
        };
        let Some(shared) = shared else {
            pull_range(staging, name, 0..artifact.size_bytes, &mut fetch).await?;
            continue;
        };
        let prefix = len_u64(PREFIX_LEN);
        pull_range(staging, name, 0..prefix, &mut fetch).await?;
        let header = task::block_in_place(|| staging.sealed_header(name))?;
        pull_range(staging, name, prefix..header, &mut fetch).await?;
        let missing = task::block_in_place(|| {
            Ok::<_, Error>(share_pieces(&shared, &staging.open_file(name)?)?)
        })?;
        for range in missing {
            pull_range(staging, name, range, &mut fetch).await?;
        }
    }
    Ok(())
}

async fn pull_range<F, Fut>(
    staging: &Staging,
    name: &str,
    range: Range<u64>,
    fetch: &mut F,
) -> Result<()>
where
    F: FnMut(Part, u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>>>,
{
    let mut offset = range.start;
    while offset < range.end {
        let part = Part::File {
            name: name.to_owned(),
            end: range.end,
        };
        let reply = fetch(part, offset).await?;
        offset = task::block_in_place(|| staging.write(name, offset, &reply))?;
    }
    Ok(())
}
