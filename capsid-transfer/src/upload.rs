use std::{
    fs,
    future::Future,
    io::Write,
    path::{Path, PathBuf},
};

use capsid_error::{Error, Result};
use capsid_host::IgnoreNotFound;
use capsid_model::checkpoint::Artifact;
use serde::{Deserialize, Serialize};

use crate::{
    extent::{advance, read_extent},
    files::MANIFEST,
    staging::Staging,
};

// One step of an upload from the host that made the files to a controller.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Step {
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

// Sends a manifest and the files under folder that it names, one step per
// request; send answers whether the receiver holds the whole copy.
pub async fn send_upload<F, Fut>(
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
pub fn receive_upload(
    staging: PathBuf,
    target: &Path,
    step: Step,
    files: impl Fn(&[u8]) -> Result<Vec<(String, Artifact)>>,
) -> Result<Option<Vec<u8>>> {
    let staged = || -> Result<(Vec<u8>, Staging)> {
        let bytes = fs::read(staging.join(MANIFEST))
            .ignore_not_found()?
            .ok_or_else(|| Error::conflict("upload has no manifest; begin the upload again"))?;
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
