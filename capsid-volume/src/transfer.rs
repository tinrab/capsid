use std::{
    fs::{self, File},
    future::Future,
    os::unix::fs::PermissionsExt,
    path::Path,
};

use capsid_core::{
    IgnoreNotFound, files,
    units::{KIB, mib},
};
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, VolumeExportDir};
use capsid_model::{
    AttemptId, VolumeId,
    checkpoint::{Artifact, Modified},
    versions,
    volume::{Source, Volume},
};
use capsid_protocol::reason;
use capsid_transfer::{
    Contents, Part, Retention, StagingPurpose, Step, inspect_artifact, modified, read_extent,
    read_manifest, set_modified, staging_path,
};
use serde::{Deserialize, Serialize};
use tokio::task;

use crate::provision;

// A volume manifest names one data file; this bounds what a peer sends.
const MAX_MANIFEST_BYTES: u64 = 64 * KIB;

// The name of the data file in a transferred copy and in its staging.
pub(crate) const DATA: &str = "data.ext4";

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Manifest {
    schema_version: u32,

    id: VolumeId,

    attempt: AttemptId,

    data: Artifact,

    modified: Modified,
}

impl Manifest {
    // Describes the data file at `data` as the data of volume.
    pub(crate) fn inspect(volume: &Volume, data: &Path) -> Result<Self> {
        Ok(Self {
            schema_version: versions::STATE_RECORD,
            id: volume.id,
            attempt: volume.attempt,
            data: inspect_artifact(data)?,
            modified: modified(data)?,
        })
    }
}

impl capsid_transfer::Manifest for Manifest {
    const CONTENTS: Contents = Contents::Plain;

    fn files(&self) -> Vec<(String, Artifact)> {
        vec![(DATA.to_owned(), self.data.clone())]
    }
}

// Checks the manifest of a volume's data against the allocation it names; a
// backup can fill a volume other than the one it was taken from.
pub(crate) fn accept(id: Option<VolumeId>, size_mib: u64, bytes: &[u8]) -> Result<Manifest> {
    let manifest: Manifest = serde_json::from_slice(bytes)?;
    if manifest.schema_version != versions::STATE_RECORD
        || id.is_some_and(|id| manifest.id != id)
        || manifest.data.size_bytes != mib(size_mib)
    {
        return Err(Error::invalid(
            "transferred volume manifest does not match its record",
        ));
    }
    Ok(manifest)
}

// Sends the data file in folder, described as the data of volume.
pub(crate) async fn send<F, Fut>(folder: &Path, volume: &Volume, send: F) -> Result<()>
where
    F: FnMut(Step) -> Fut,
    Fut: Future<Output = Result<bool>>,
{
    let manifest = task::block_in_place(|| Manifest::inspect(volume, &folder.join(DATA)))?;
    let bytes = serde_json::to_vec(&manifest)?;
    capsid_transfer::upload(folder, bytes, &manifest, send).await
}

// Answers one transfer request for the data held in folder.
pub(crate) fn read_from(folder: &VolumeExportDir, part: &Part, offset: u64) -> Result<Vec<u8>> {
    match part {
        Part::Manifest => read_manifest(folder, MAX_MANIFEST_BYTES)
            .ignore_not_found()?
            .ok_or_else(|| Error::busy("the volume's data has not reached this controller")),
        Part::File { name, end } if name == DATA => read_extent(&folder.data(), offset, *end),
        Part::File { .. } => Err(Error::invalid("a volume has no such file")),
    }
}

// Sends a volume this worker holds to its controller for a move. Nothing
// mounts the volume while it moves.
pub async fn upload<F, Fut>(root: &StateRoot, volume: &Volume, upload: F) -> Result<()>
where
    F: FnMut(Step) -> Fut,
    Fut: Future<Output = Result<bool>>,
{
    send(&root.volume(volume.id), volume, upload).await
}

// Applies one upload step on the controller and answers whether the
// volume's data is now published there.
pub fn receive(root: &StateRoot, volume: &Volume, step: Step) -> Result<bool> {
    capsid_transfer::receive(&root.volume_export(volume.id), step, |bytes| {
        let manifest = accept(Some(volume.id), volume.spec.size_mib, bytes)?;
        if manifest.attempt != volume.attempt {
            return Err(Error::invalid(
                "uploaded volume belongs to another allocation",
            ));
        }
        Ok(manifest)
    })
}

// Answers one transfer request for a moving volume's data on a controller.
pub fn read(root: &StateRoot, id: VolumeId, part: &Part, offset: u64) -> Result<Vec<u8>> {
    read_from(&root.volume_export(id), part, offset)
}

// Removes a controller's copy of a volume whose move finished.
pub fn discard(root: &StateRoot, id: VolumeId) -> Result<()> {
    capsid_transfer::discard(&root.volume_export(id))
}

// Copies the data of the volume this one moves from, or of the backup it is
// filled from, then publishes it as this worker's allocation.
pub async fn import<F, Fut>(root: &StateRoot, volume: &Volume, request: F) -> Result<()>
where
    F: FnMut(Part, u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>>>,
{
    let source = match volume.source {
        Some(Source::Volume { id }) => Some(id),
        Some(Source::Backup { .. }) => None,
        Some(Source::Checkpoint { .. }) | None => {
            return Err(Error::internal(
                "an imported volume names neither a volume nor a backup",
            ));
        }
    };
    let folder = root.volume(volume.id);
    let data = folder.data();
    if !task::block_in_place(|| data.try_exists())? {
        let imported = folder.import();
        task::block_in_place(|| -> Result<()> {
            files::private_directory(&folder)?;
            fs::remove_dir_all(&imported).ignore_not_found()?;
            Ok(())
        })?;
        let manifest = capsid_transfer::fetch(
            staging_path(&folder, StagingPurpose::Import),
            &imported,
            Retention::Keep,
            |bytes| accept(source, volume.spec.size_mib, bytes),
            request,
        )
        .await?;
        task::block_in_place(|| -> Result<()> {
            let copy = imported.join(DATA);
            fs::set_permissions(&copy, fs::Permissions::from_mode(0o600))?;
            set_modified(&File::options().write(true).open(&copy)?, manifest.modified)?;
            capsid_host::rename_durable(&copy, &data)?;
            fs::remove_dir_all(&imported)?;
            Ok(())
        })?;
    }

    task::block_in_place(|| provision::publish_import(root, volume))
}

// Fails the allocation of a volume whose imported data cannot match.
pub fn fail_import(root: &StateRoot, id: VolumeId, error: &Error) -> Result<()> {
    Ok(capsid_host::atomic_json(
        &root.volume(id).failed(),
        &reason::of(error),
    )?)
}
