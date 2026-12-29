use std::{
    fs,
    future::Future,
    io::Write,
    path::{Path, PathBuf},
};

use capsid_core::{IgnoreNotFound, files};
use capsid_error::{Error, Result};
use capsid_host::{FETCHED, MANIFEST};
use capsid_model::checkpoint::Artifact;
use serde::{Deserialize, Serialize};
use tokio::task;

use crate::{
    extent::{Extent, Part, read_extent},
    staging::{Staging, StagingPurpose, pull, staging_path},
    sweep::Retention,
};

// What the digests of a folder's files are of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Contents {
    // All bytes of each file.
    Plain,

    // What each sealed file holds, as `sealed_digest` takes it.
    Sealed,
}

// The manifest of a transferred folder, which names the files it holds with
// their sizes and digests.
pub trait Manifest {
    const CONTENTS: Contents;

    fn files(&self) -> Vec<(String, Artifact)>;

    // A folder on this host with earlier versions of the same sealed files, whose
    // pieces need not travel again.
    fn earlier(&self) -> Option<&Path> {
        None
    }
}

// One step of an upload from the host that made the files to a controller.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Step {
    Begin {
        #[serde(with = "capsid_core::encoding")]
        manifest: Vec<u8>,
    },

    Extent {
        name: String,
        offset: u64,
        #[serde(with = "capsid_core::encoding")]
        reply: Vec<u8>,
    },

    Finish,

    // The sender could not make the files; the receiver records why.
    Fail {
        reason: String,
    },
}

// Whether the folder `target` is published.
pub fn present(target: &Path) -> bool {
    target.join(MANIFEST).is_file()
}

// Copies a folder from a holder into `staging`, then publishes it at `target`
// with its manifest. `accept` checks the manifest the holder sends.
pub async fn fetch<M, F, Fut>(
    staging: PathBuf,
    target: &Path,
    retention: Retention,
    accept: impl FnOnce(&[u8]) -> Result<M>,
    mut request: F,
) -> Result<M>
where
    M: Manifest,
    F: FnMut(Part, u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>>>,
{
    let bytes = request(Part::Manifest, 0).await?;
    let manifest = accept(&bytes)?;
    let staged = task::block_in_place(|| Staging::create(staging, manifest.files(), M::CONTENTS))?;
    pull(&staged, manifest.earlier(), &mut request).await?;
    let mut extras = vec![(MANIFEST, bytes.as_slice())];
    if retention == Retention::Sweep {
        extras.push((FETCHED, b"".as_slice()));
    }

    task::block_in_place(|| staged.publish(target, &extras))?;
    Ok(manifest)
}

// Sends a manifest and the files in `folder` that it names, one step per
// request; `send` answers whether the receiver holds the whole copy.
pub async fn upload<M, F, Fut>(
    folder: &Path,
    bytes: Vec<u8>,
    manifest: &M,
    mut send: F,
) -> Result<()>
where
    M: Manifest,
    F: FnMut(Step) -> Fut,
    Fut: Future<Output = Result<bool>>,
{
    if send(Step::Begin { manifest: bytes }).await? {
        return Ok(());
    }

    for (name, artifact) in manifest.files() {
        let mut offset = 0;
        while offset < artifact.size_bytes {
            let reply = task::block_in_place(|| {
                read_extent(&folder.join(&name), offset, artifact.size_bytes)
            })?;
            let next = Extent::parse(offset, artifact.size_bytes, &reply)?.next;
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

// Applies one upload step to the staging beside `target` and answers whether
// the folder is published there. `accept` checks the uploaded manifest.
pub fn receive<M: Manifest>(
    target: &Path,
    step: Step,
    accept: impl Fn(&[u8]) -> Result<M>,
) -> Result<bool> {
    if present(target) {
        return Ok(true);
    }

    let staging = staging_path(target, StagingPurpose::Receive);
    let staged = || -> Result<(Vec<u8>, Staging)> {
        let bytes = fs::read(staging.join(MANIFEST))
            .ignore_not_found()?
            .ok_or_else(|| Error::conflict("upload has no manifest; begin the upload again"))?;
        let files = accept(&bytes)?.files();
        Ok((bytes, Staging::open(staging.clone(), files, M::CONTENTS)?))
    };
    match step {
        Step::Begin { manifest } => {
            Staging::create(staging.clone(), accept(&manifest)?.files(), M::CONTENTS)?;
            files::atomic_write(&staging.join(MANIFEST), |file| file.write_all(&manifest))?;
            Ok(false)
        }
        Step::Extent {
            name,
            offset,
            reply,
        } => {
            staged()?.1.write(&name, offset, &reply)?;
            Ok(false)
        }
        Step::Finish => {
            let (_, staging) = staged()?;
            staging.publish(target, &[])?;
            Ok(true)
        }
        Step::Fail { reason } => Err(Error::invalid(format!("the sender failed: {reason}"))),
    }
}

// Removes the folder `target` and every staging beside it.
pub fn discard(target: &Path) -> Result<()> {
    fs::remove_dir_all(target).ignore_not_found()?;
    for &purpose in StagingPurpose::ALL {
        fs::remove_dir_all(staging_path(target, purpose)).ignore_not_found()?;
    }
    Ok(())
}
