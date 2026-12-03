use std::{
    collections::BTreeSet,
    fs,
    future::Future,
    io::{Read as _, Write as _},
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use cell_host::IgnoreNotFound;
use cell_model::{
    checkpoint::{Artifact, Manifest},
    versions,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Part, Staging, advance, pull, read_extent};
use crate::{
    error::{Error, Result},
    supervisor::checkpoint::{directory, open_file},
};

// The manifest carries the instance spec, whose environment and arguments
// are bounded by the API's request limits.
const MAX_MANIFEST_BYTES: u64 = 1024 * 1024;

// A checkpoint a worker fetched is removed this long after no attempt names it.
const SWEEP_GRACE: Duration = Duration::from_secs(10 * 60);

// Marks a checkpoint directory that a worker fetched from its controller,
// which only the worker's sweep may remove.
const FETCHED: &str = "fetched";

const MANIFEST: &str = "manifest.json";

const FILES: [&str; 3] = ["memory", "machine", "private.ext4"];

// One step of a worker's upload of a checkpoint it captured.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Step {
    Begin {
        #[serde(with = "cell_protocol::encoding")]
        manifest: Vec<u8>,
    },

    Extent {
        name: String,
        offset: u64,
        #[serde(with = "cell_protocol::encoding")]
        reply: Vec<u8>,
    },

    Finish,
}

fn files(manifest: &Manifest) -> Vec<(String, Artifact)> {
    FILES
        .into_iter()
        .zip([
            &manifest.memory,
            &manifest.machine_state,
            &manifest.private_disk,
        ])
        .map(|(name, artifact)| (name.to_owned(), artifact.clone()))
        .collect()
}

fn staging(root: &Path, id: Uuid, purpose: &str) -> PathBuf {
    root.join("checkpoints").join(format!(".{id}.{purpose}"))
}

pub(crate) fn present(root: &Path, id: Uuid) -> bool {
    directory(root, id).join(MANIFEST).is_file()
}

// Answers one transfer request for a checkpoint held under root.
pub(crate) fn read(root: &Path, id: Uuid, part: &Part, offset: u64) -> Result<Vec<u8>> {
    let folder = directory(root, id);
    match part {
        Part::Manifest => {
            let mut bytes = Vec::new();
            open_file(&folder.join(MANIFEST))?
                .take(MAX_MANIFEST_BYTES + 1)
                .read_to_end(&mut bytes)?;
            if bytes.len() as u64 > MAX_MANIFEST_BYTES {
                return Err(Error::invalid("checkpoint manifest exceeds its bound"));
            }
            Ok(bytes)
        }
        Part::File { name } if FILES.contains(&name.as_str()) => {
            read_extent(&folder.join(name), offset)
        }
        Part::File { .. } => Err(Error::invalid("a checkpoint has no such file")),
    }
}

// Checks a manifest that arrives for checkpoint id against the one its
// record holds, when the receiver has the record.
fn accept(id: Uuid, bytes: &[u8], expected: Option<&Manifest>) -> Result<Manifest> {
    let manifest: Manifest = serde_json::from_slice(bytes)?;
    if manifest.id != id
        || manifest.version != versions::STATE_RECORD
        || expected.is_some_and(|expected| *expected != manifest)
    {
        return Err(Error::invalid(
            "transferred checkpoint manifest does not match its record",
        ));
    }
    Ok(manifest)
}

// Copies a checkpoint from a holder into root. A worker marks its copy as
// fetched so that its sweep removes it once no restore names it.
pub(crate) async fn fetch<F, Fut>(
    root: &Path,
    id: Uuid,
    expected: Option<&Manifest>,
    fetched: bool,
    mut request: F,
) -> Result<()>
where
    F: FnMut(Part, u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>>>,
{
    let bytes = request(Part::Manifest, 0).await?;
    let manifest = accept(id, &bytes, expected)?;
    let staged = tokio::task::block_in_place(|| {
        Staging::create(staging(root, id, "fetch"), files(&manifest))
    })?;
    pull(&staged, &mut request).await?;
    let mut extras = vec![(MANIFEST, bytes.as_slice())];
    if fetched {
        extras.push((FETCHED, b"".as_slice()));
    }
    tokio::task::block_in_place(|| staged.publish(&directory(root, id), &extras))
}

// Sends a checkpoint this worker captured to its controller, one step per
// request; send answers whether the controller holds the whole copy.
pub(crate) async fn upload<F, Fut>(root: &Path, id: Uuid, mut send: F) -> Result<()>
where
    F: FnMut(Step) -> Fut,
    Fut: Future<Output = Result<bool>>,
{
    let folder = directory(root, id);
    let bytes = tokio::task::block_in_place(|| read(root, id, &Part::Manifest, 0))?;
    let manifest = accept(id, &bytes, None)?;
    if send(Step::Begin { manifest: bytes }).await? {
        return Ok(());
    }

    for (name, artifact) in files(&manifest) {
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
    Err(Error::internal(
        "controller did not publish the uploaded checkpoint",
    ))
}

// Applies one upload step on the controller and answers whether the
// checkpoint is now published there.
pub(crate) fn receive(root: &Path, manifest: &Manifest, step: Step) -> Result<bool> {
    if present(root, manifest.id) {
        return Ok(true);
    }

    let path = staging(root, manifest.id, "receive");
    match step {
        Step::Begin { manifest: bytes } => {
            accept(manifest.id, &bytes, Some(manifest))?;
            Staging::create(path.clone(), files(manifest))?;
            cell_host::atomic_write(&path.join(MANIFEST), |file| file.write_all(&bytes))?;
            Ok(false)
        }
        Step::Extent {
            name,
            offset,
            reply,
        } => {
            Staging::open(path, files(manifest))?.write(&name, offset, &reply)?;
            Ok(false)
        }
        Step::Finish => {
            if !path.join(MANIFEST).is_file() {
                return Err(Error::conflict(
                    "checkpoint upload has no manifest; begin the upload again",
                ));
            }

            Staging::open(path, files(manifest))?.publish(&directory(root, manifest.id), &[])?;
            Ok(true)
        }
    }
}

// Removes a controller's copy of a checkpoint that was removed.
pub(crate) fn discard(root: &Path, id: Uuid) -> Result<()> {
    for path in [
        directory(root, id),
        staging(root, id, "receive"),
        staging(root, id, "fetch"),
    ] {
        fs::remove_dir_all(path).ignore_not_found()?;
    }
    Ok(())
}

// Removes fetched checkpoints that no restore names once SWEEP_GRACE has
// passed since the fetch, and staging that a failed transfer left.
pub(crate) fn sweep(root: &Path, referenced: &BTreeSet<Uuid>) -> Result<usize> {
    let entries = match fs::read_dir(root.join("checkpoints")) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error.into()),
    };
    let now = SystemTime::now();
    let old = |path: &Path| -> Result<bool> {
        Ok(now
            .duration_since(fs::symlink_metadata(path)?.modified()?)
            .unwrap_or_default()
            >= SWEEP_GRACE)
    };
    let mut removed = 0;
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('.') {
            if (name.ends_with(".fetch") || name.ends_with(".receive")) && old(&entry.path())? {
                fs::remove_dir_all(entry.path()).ignore_not_found()?;
            }

            continue;
        }

        let Ok(id) = name.parse::<Uuid>() else {
            continue;
        };
        let marker = entry.path().join(FETCHED);
        if referenced.contains(&id) || !marker.is_file() || !old(&marker)? {
            continue;
        }

        fs::remove_dir_all(entry.path()).ignore_not_found()?;
        removed += 1;
    }
    Ok(removed)
}

#[cfg(test)]
mod tests;
