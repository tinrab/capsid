use std::{collections::BTreeSet, fs, future::Future, path::Path};

use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_model::{
    CheckpointId,
    checkpoint::{Artifact, Manifest},
    versions,
};
use capsid_runtime::firecracker::{PRIVATE_DISK, SNAPSHOT_MACHINE, SNAPSHOT_MEMORY};
use capsid_transfer::{
    FETCHED, MANIFEST, Part, Retention, Staging, StagingPurpose, Step, pull, read_extent,
    read_manifest, receive_upload, send_upload, staging_path, sweep_fetched,
};

// The manifest carries the instance spec, whose environment and arguments
// are bounded by the API's request limits.
const MAX_MANIFEST_BYTES: u64 = 1024 * 1024;

const FILES: [&str; 3] = [SNAPSHOT_MEMORY, SNAPSHOT_MACHINE, PRIVATE_DISK];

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

pub fn present(root: &Path, id: CheckpointId) -> bool {
    root.checkpoint(id).join(MANIFEST).is_file()
}

// Answers one transfer request for a checkpoint held under root.
pub fn read(root: &Path, id: CheckpointId, part: &Part, offset: u64) -> Result<Vec<u8>> {
    let folder = root.checkpoint(id);
    match part {
        Part::Manifest => read_manifest(&folder, MAX_MANIFEST_BYTES),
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

// Copies a checkpoint from a holder into root. A worker's copy is swept once
// no restore names it.
pub async fn fetch<F, Fut>(
    root: &Path,
    id: CheckpointId,
    expected: Option<&Manifest>,
    retention: Retention,
    mut request: F,
) -> Result<()>
where
    F: FnMut(Part, u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>>>,
{
    let bytes = request(Part::Manifest, 0).await?;
    let manifest = accept(id, &bytes, expected)?;
    let staged = tokio::task::block_in_place(|| {
        Staging::create(
            staging_path(&root.checkpoints(), id, StagingPurpose::Fetch),
            files(&manifest),
        )
    })?;
    pull(&staged, &mut request).await?;
    let mut extras = vec![(MANIFEST, bytes.as_slice())];
    if retention == Retention::Sweep {
        extras.push((FETCHED, b"".as_slice()));
    }
    tokio::task::block_in_place(|| staged.publish(&root.checkpoint(id), &extras))
}

// Sends a checkpoint this worker captured to its controller.
pub async fn upload<F, Fut>(root: &Path, id: CheckpointId, send: F) -> Result<()>
where
    F: FnMut(Step) -> Fut,
    Fut: Future<Output = Result<bool>>,
{
    let bytes = tokio::task::block_in_place(|| read(root, id, &Part::Manifest, 0))?;
    let manifest = accept(id, &bytes, None)?;
    send_upload(&root.checkpoint(id), bytes, files(&manifest), send).await
}

// Applies one upload step on the controller and answers whether the
// checkpoint is now published there.
pub fn receive(root: &Path, manifest: &Manifest, step: Step) -> Result<bool> {
    if present(root, manifest.id) {
        return Ok(true);
    }

    let published = receive_upload(
        staging_path(&root.checkpoints(), manifest.id, StagingPurpose::Receive),
        &root.checkpoint(manifest.id),
        step,
        |bytes| Ok(files(&accept(manifest.id, bytes, Some(manifest))?)),
    )?;
    Ok(published.is_some())
}

// Removes a controller's copy of a checkpoint that was removed.
pub fn discard(root: &Path, id: CheckpointId) -> Result<()> {
    let checkpoints = root.checkpoints();
    for path in [
        root.checkpoint(id),
        staging_path(&checkpoints, id, StagingPurpose::Receive),
        staging_path(&checkpoints, id, StagingPurpose::Fetch),
    ] {
        fs::remove_dir_all(path).ignore_not_found()?;
    }
    Ok(())
}

// Removes fetched checkpoints that no restore names, and staging that a
// failed transfer left.
pub fn sweep(root: &Path, referenced: &BTreeSet<CheckpointId>) -> Result<usize> {
    sweep_fetched(&root.checkpoints(), referenced, |_| Ok(Some(())))
}

#[cfg(test)]
mod tests;
