use std::{
    collections::BTreeSet,
    fs,
    future::Future,
    io::Read as _,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use capsid_checkpoint::{directory, open_file};
use capsid_error::{Error, Result};
use capsid_host::IgnoreNotFound;
use capsid_model::{
    CheckpointId,
    checkpoint::{Artifact, Manifest},
    versions,
};

use super::{
    Part, Staging, Step, pull, read_extent, receive as receive_upload, upload as send_upload,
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

fn staging(root: &Path, id: CheckpointId, purpose: &str) -> PathBuf {
    root.join("checkpoints").join(format!(".{id}.{purpose}"))
}

pub fn present(root: &Path, id: CheckpointId) -> bool {
    directory(root, id).join(MANIFEST).is_file()
}

// Answers one transfer request for a checkpoint held under root.
pub fn read(root: &Path, id: CheckpointId, part: &Part, offset: u64) -> Result<Vec<u8>> {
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
fn accept(id: CheckpointId, bytes: &[u8], expected: Option<&Manifest>) -> Result<Manifest> {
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
pub async fn fetch<F, Fut>(
    root: &Path,
    id: CheckpointId,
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

// Sends a checkpoint this worker captured to its controller.
pub async fn upload<F, Fut>(root: &Path, id: CheckpointId, send: F) -> Result<()>
where
    F: FnMut(Step) -> Fut,
    Fut: Future<Output = Result<bool>>,
{
    let bytes = tokio::task::block_in_place(|| read(root, id, &Part::Manifest, 0))?;
    let manifest = accept(id, &bytes, None)?;
    send_upload(&directory(root, id), bytes, files(&manifest), send).await
}

// Applies one upload step on the controller and answers whether the
// checkpoint is now published there.
pub fn receive(root: &Path, manifest: &Manifest, step: Step) -> Result<bool> {
    if present(root, manifest.id) {
        return Ok(true);
    }

    let published = receive_upload(
        staging(root, manifest.id, "receive"),
        &directory(root, manifest.id),
        step,
        |bytes| Ok(files(&accept(manifest.id, bytes, Some(manifest))?)),
    )?;
    Ok(published.is_some())
}

// Removes a controller's copy of a checkpoint that was removed.
pub fn discard(root: &Path, id: CheckpointId) -> Result<()> {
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
pub fn sweep(root: &Path, referenced: &BTreeSet<CheckpointId>) -> Result<usize> {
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

        let Ok(id) = name.parse::<CheckpointId>() else {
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
