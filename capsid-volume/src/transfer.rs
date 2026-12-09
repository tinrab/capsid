use std::{fs, future::Future, os::unix::fs::PermissionsExt, path::Path};

use capsid_core::{IgnoreNotFound, files, units::mib};
use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_model::{
    AttemptId, VolumeId,
    checkpoint::Artifact,
    versions,
    volume::{Source, Volume},
};
use capsid_protocol::reason;
use capsid_transfer::{
    MANIFEST, Part, Staging, StagingPurpose, Step, inspect_artifact, pull, read_extent,
    read_manifest, receive_upload, send_upload, staging_path, sweep_staging,
};
use serde::{Deserialize, Serialize};

use crate::{DATA, FAILED, provision};

// A volume manifest names one data file; this bounds what a peer sends.
const MAX_MANIFEST_BYTES: u64 = 64 * 1024;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Manifest {
    version: u32,

    id: VolumeId,

    attempt: AttemptId,

    pub(crate) data: Artifact,
}

impl Manifest {
    // Describes the data file in folder as the data of volume.
    pub(crate) fn inspect(volume: &Volume, folder: &Path) -> Result<Self> {
        Ok(Self {
            version: versions::STATE_RECORD,
            id: volume.id,
            attempt: volume.attempt,
            data: inspect_artifact(&folder.join(DATA))?,
        })
    }
}

// Checks the manifest of a volume's data against the allocation it names; a
// backup can fill a volume other than the one it was taken from.
pub(crate) fn accept(id: Option<VolumeId>, size_mib: u64, bytes: &[u8]) -> Result<Manifest> {
    let manifest: Manifest = serde_json::from_slice(bytes)?;
    if manifest.version != versions::STATE_RECORD
        || id.is_some_and(|id| manifest.id != id)
        || manifest.data.size_bytes != mib(size_mib)
    {
        return Err(Error::invalid(
            "transferred volume manifest does not match its record",
        ));
    }
    Ok(manifest)
}

// The files a volume transfer carries.
pub(crate) fn files(manifest: Manifest) -> Vec<(String, Artifact)> {
    vec![(DATA.to_owned(), manifest.data)]
}

// Sends the data file in folder, described as the data of volume.
pub(crate) async fn send<F, Fut>(folder: &Path, volume: &Volume, send: F) -> Result<()>
where
    F: FnMut(Step) -> Fut,
    Fut: Future<Output = Result<bool>>,
{
    let manifest = tokio::task::block_in_place(|| Manifest::inspect(volume, folder))?;
    let bytes = serde_json::to_vec(&manifest)?;
    send_upload(folder, bytes, files(manifest), send).await
}

// Answers one transfer request for the data held in folder.
pub(crate) fn read_from(folder: &Path, part: &Part, offset: u64) -> Result<Vec<u8>> {
    match part {
        Part::Manifest => read_manifest(folder, MAX_MANIFEST_BYTES)
            .ignore_not_found()?
            .ok_or_else(|| Error::busy("the volume's data has not reached this controller")),
        Part::File { name } if name == DATA => read_extent(&folder.join(DATA), offset),
        Part::File { .. } => Err(Error::invalid("a volume has no such file")),
    }
}

// Sends a volume this worker holds to its controller for a move. Nothing
// mounts the volume while it moves.
pub async fn upload<F, Fut>(root: &Path, volume: &Volume, upload: F) -> Result<()>
where
    F: FnMut(Step) -> Fut,
    Fut: Future<Output = Result<bool>>,
{
    send(&root.volume(volume.id), volume, upload).await
}

// Applies one upload step on the controller and answers whether the
// volume's data is now published there.
pub fn receive(root: &Path, volume: &Volume, step: Step) -> Result<bool> {
    let directory = root.volume_exports().join(volume.id.to_string());
    if directory.join(MANIFEST).is_file() {
        return Ok(true);
    }

    let published = receive_upload(
        staging_path(&root.volume_exports(), volume.id, StagingPurpose::Receive),
        &directory,
        step,
        |bytes| {
            let manifest = accept(Some(volume.id), volume.spec.size_mib, bytes)?;
            if manifest.attempt != volume.attempt {
                return Err(Error::invalid(
                    "uploaded volume belongs to another allocation",
                ));
            }
            Ok(files(manifest))
        },
    )?;
    Ok(published.is_some())
}

// Answers one transfer request for a moving volume's data on a controller.
pub fn read(root: &Path, id: VolumeId, part: &Part, offset: u64) -> Result<Vec<u8>> {
    read_from(&root.volume_exports().join(id.to_string()), part, offset)
}

// Removes a controller's copy of a volume whose move finished.
pub fn discard(root: &Path, id: VolumeId) -> Result<()> {
    for path in [
        root.volume_exports().join(id.to_string()),
        staging_path(&root.volume_exports(), id, StagingPurpose::Receive),
    ] {
        fs::remove_dir_all(path).ignore_not_found()?;
    }
    Ok(())
}

// Copies the data of the volume this one moves from, or of the backup it is
// filled from, then publishes it as this worker's allocation.
pub async fn import<F, Fut>(root: &Path, volume: &Volume, mut request: F) -> Result<()>
where
    F: FnMut(Part, u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>>>,
{
    let source = match volume.source {
        Some(Source::Volume { id }) => Some(id),
        Some(Source::Backup { .. }) => None,
        None => return Err(Error::internal("an imported volume names no source")),
    };
    let folder = root.volume(volume.id);
    let data = folder.join(DATA);
    if !tokio::task::block_in_place(|| data.try_exists())? {
        let bytes = request(Part::Manifest, 0).await?;
        let manifest = accept(source, volume.spec.size_mib, &bytes)?;
        let stage = staging_path(&root.volumes(), volume.id, StagingPurpose::Import);
        let staged = tokio::task::block_in_place(|| -> Result<Staging> {
            sweep_staging(&root.volumes())?;
            Staging::create(stage, files(manifest))
        })?;
        pull(&staged, &mut request).await?;
        tokio::task::block_in_place(|| -> Result<()> {
            files::private_directory(&folder)?;
            let imported = folder.join("import");
            fs::remove_dir_all(&imported).ignore_not_found()?;
            staged.publish(&imported, &[])?;
            fs::set_permissions(imported.join(DATA), fs::Permissions::from_mode(0o600))?;
            capsid_host::rename_durable(&imported.join(DATA), &data)?;
            fs::remove_dir_all(&imported)?;
            Ok(())
        })?;
    }

    tokio::task::block_in_place(|| provision::publish_import(root, volume))
}

// Fails the allocation of a volume whose imported data cannot match.
pub fn fail_import(root: &Path, id: VolumeId, error: &Error) -> Result<()> {
    Ok(capsid_host::atomic_json(
        &root.volume(id).join(FAILED),
        &reason::of(error),
    )?)
}
