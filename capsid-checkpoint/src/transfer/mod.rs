pub mod lazy;

use std::{collections::BTreeSet, future::Future, path::Path};

use capsid_core::Scratch;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    CheckpointId,
    checkpoint::{Artifact, Manifest},
    versions,
};
use capsid_runtime::firecracker::{PRIVATE_DISK, SNAPSHOT_MACHINE, SNAPSHOT_MEMORY};
use capsid_transfer::{
    Part, Retention, StagingPurpose, Step, read_extent, read_manifest, staging_path, sweep_fetched,
};
use tokio::task;

use crate::ledger::{self, Reservation};

// The manifest carries the instance spec, whose environment and arguments
// are bounded by the API's request limits.
const MAX_MANIFEST_BYTES: u64 = 1024 * 1024;

const FILES: [&str; 3] = [SNAPSHOT_MEMORY, SNAPSHOT_MACHINE, PRIVATE_DISK];

// A checkpoint's manifest as the transfer reads it.
struct Transferred(Manifest);

impl capsid_transfer::Manifest for Transferred {
    fn files(&self) -> Vec<(String, Artifact)> {
        FILES
            .into_iter()
            .zip([&self.0.memory, &self.0.machine_state, &self.0.private_disk])
            .map(|(name, artifact)| (name.to_owned(), artifact.clone()))
            .collect()
    }
}

pub fn present(root: &StateRoot, id: CheckpointId) -> bool {
    capsid_transfer::present(&root.checkpoint(id))
}

// Answers one transfer request for a checkpoint held under root.
pub fn read(root: &StateRoot, id: CheckpointId, part: &Part, offset: u64) -> Result<Vec<u8>> {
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
fn accept(id: CheckpointId, bytes: &[u8], expected: Option<&Manifest>) -> Result<Transferred> {
    let manifest: Manifest = serde_json::from_slice(bytes)?;
    if manifest.id != id
        || manifest.version != versions::CHECKPOINT
        || expected.is_some_and(|expected| *expected != manifest)
    {
        return Err(Error::invalid(
            "transferred checkpoint manifest does not match its record",
        ));
    }
    Ok(Transferred(manifest))
}

fn reserve(root: &StateRoot, manifest: &Transferred, staging: &Path) -> Result<Reservation> {
    let Transferred(manifest) = manifest;
    ledger::reserve(
        root,
        manifest.project,
        manifest.size_bytes(),
        vec![staging.to_owned()],
    )
}

// Copies a checkpoint from a holder into root. A worker's copy is swept once
// no restore names it.
pub async fn fetch<F, Fut>(
    root: &StateRoot,
    id: CheckpointId,
    expected: Option<&Manifest>,
    retention: Retention,
    request: F,
) -> Result<()>
where
    F: FnMut(Part, u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>>>,
{
    let target = root.checkpoint(id);
    // A fetch that fails or is stopped leaves nothing behind.
    let staging = Scratch::new(staging_path(&target, StagingPurpose::Fetch));
    let mut reserved = None;
    capsid_transfer::fetch(
        staging.path().to_owned(),
        &target,
        retention,
        |bytes| {
            let manifest = accept(id, bytes, expected)?;
            reserved = Some(reserve(root, &manifest, staging.path())?);
            Ok(manifest)
        },
        request,
    )
    .await?;
    // The files count for themselves once they are in place.
    drop(reserved);
    Ok(())
}

// Sends a checkpoint this worker captured to its controller.
pub async fn upload<F, Fut>(root: &StateRoot, id: CheckpointId, send: F) -> Result<()>
where
    F: FnMut(Step) -> Fut,
    Fut: Future<Output = Result<bool>>,
{
    let bytes = task::block_in_place(|| read(root, id, &Part::Manifest, 0))?;
    let manifest = accept(id, &bytes, None)?;
    capsid_transfer::upload(&root.checkpoint(id), bytes, &manifest, send).await
}

// Applies one upload step on the controller and answers whether the
// checkpoint is now published there.
pub fn receive(root: &StateRoot, manifest: &Manifest, step: Step) -> Result<bool> {
    let target = root.checkpoint(manifest.id);
    // Between the steps of an upload, its staging holds the space.
    let _reserved = match &step {
        Step::Begin { manifest: bytes } if !capsid_transfer::present(&target) => Some(reserve(
            root,
            &accept(manifest.id, bytes, Some(manifest))?,
            &staging_path(&target, StagingPurpose::Receive),
        )?),
        _ => None,
    };
    capsid_transfer::receive(&target, step, |bytes| {
        accept(manifest.id, bytes, Some(manifest))
    })
}

// Removes a controller's copy of a checkpoint that was removed.
pub fn discard(root: &StateRoot, id: CheckpointId) -> Result<()> {
    capsid_transfer::discard(&root.checkpoint(id))
}

// Removes fetched checkpoints that no restore names, and staging that a
// failed transfer left.
pub fn sweep(root: &StateRoot, referenced: &BTreeSet<CheckpointId>) -> Result<usize> {
    sweep_fetched(&root.checkpoints(), referenced)
}

#[cfg(test)]
mod tests;
