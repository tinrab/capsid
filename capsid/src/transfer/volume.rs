use std::{
    fs,
    future::Future,
    os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
};

use capsid_host::IgnoreNotFound;
use capsid_model::{
    AttemptId, BackupId, VolumeId,
    checkpoint::Artifact,
    versions,
    volume::{Source, Volume, backup::Backup},
};
use serde::{Deserialize, Serialize};

use super::{
    Part, Staging, Step, pull, read_extent, receive as receive_upload, upload as send_upload,
};
use crate::{
    error::{Error, Result},
    supervisor::checkpoint::inspect_artifact,
    volume::{directory as volume_directory, provision},
};

const DATA: &str = "data.ext4";

const MANIFEST: &str = "manifest.json";

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u32,

    id: VolumeId,

    attempt: AttemptId,

    data: Artifact,
}

fn exports(root: &Path) -> PathBuf {
    root.join("volume-exports")
}

fn directory(root: &Path, id: VolumeId) -> PathBuf {
    exports(root).join(id.to_string())
}

fn staging(root: &Path, id: VolumeId, purpose: &str) -> PathBuf {
    exports(root).join(format!(".{id}.{purpose}"))
}

pub(crate) fn backups(root: &Path) -> PathBuf {
    root.join("volume-backups")
}

fn backup_directory(root: &Path, id: BackupId) -> PathBuf {
    backups(root).join(id.to_string())
}

fn backup_staging(root: &Path, id: BackupId, purpose: &str) -> PathBuf {
    backups(root).join(format!(".{id}.{purpose}"))
}

// Checks the manifest of a volume's data against the allocation it names; a
// backup can fill a volume other than the one it was taken from.
fn accept(id: Option<VolumeId>, size_mib: u64, bytes: &[u8]) -> Result<Manifest> {
    let manifest: Manifest = serde_json::from_slice(bytes)?;
    if manifest.version != versions::STATE_RECORD
        || id.is_some_and(|id| manifest.id != id)
        || manifest.data.size_bytes != size_mib * 1024 * 1024
    {
        return Err(Error::invalid(
            "transferred volume manifest does not match its record",
        ));
    }
    Ok(manifest)
}

// Sends a volume this worker holds to its controller for a move. Nothing
// mounts the volume while it moves.
pub(crate) async fn upload<F, Fut>(root: &Path, volume: &Volume, send: F) -> Result<()>
where
    F: FnMut(Step) -> Fut,
    Fut: Future<Output = Result<bool>>,
{
    let folder = volume_directory(root, volume.id);
    let data = tokio::task::block_in_place(|| inspect_artifact(&folder.join(DATA)))?;
    let manifest = Manifest {
        version: versions::STATE_RECORD,
        id: volume.id,
        attempt: volume.attempt,
        data: data.clone(),
    };
    let bytes = serde_json::to_vec(&manifest)?;
    send_upload(&folder, bytes, vec![(DATA.to_owned(), data)], send).await
}

// Applies one upload step on the controller and answers whether the
// volume's data is now published there.
pub(crate) fn receive(root: &Path, volume: &Volume, step: Step) -> Result<bool> {
    if directory(root, volume.id).join(MANIFEST).is_file() {
        return Ok(true);
    }

    let published = receive_upload(
        staging(root, volume.id, "receive"),
        &directory(root, volume.id),
        step,
        |bytes| {
            let manifest = accept(Some(volume.id), volume.spec.size_mib, bytes)?;
            if manifest.attempt != volume.attempt {
                return Err(Error::invalid(
                    "uploaded volume belongs to another allocation",
                ));
            }
            Ok(vec![(DATA.to_owned(), manifest.data)])
        },
    )?;
    Ok(published.is_some())
}

// Answers one transfer request for a moving volume's data on a controller.
pub(crate) fn read(root: &Path, id: VolumeId, part: &Part, offset: u64) -> Result<Vec<u8>> {
    read_from(&directory(root, id), part, offset)
}

pub(crate) fn read_backup(root: &Path, id: BackupId, part: &Part, offset: u64) -> Result<Vec<u8>> {
    read_from(&backup_directory(root, id), part, offset)
}

fn read_from(folder: &Path, part: &Part, offset: u64) -> Result<Vec<u8>> {
    match part {
        Part::Manifest => Ok(fs::read(folder.join(MANIFEST)).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                Error::busy("the volume's data has not reached this controller")
            } else {
                error.into()
            }
        })?),
        Part::File { name } if name == DATA => read_extent(&folder.join(DATA), offset),
        Part::File { .. } => Err(Error::invalid("a volume has no such file")),
    }
}

// Removes a controller's copy of a volume whose move finished.
pub(crate) fn discard(root: &Path, id: VolumeId) -> Result<()> {
    for path in [directory(root, id), staging(root, id, "receive")] {
        fs::remove_dir_all(path).ignore_not_found()?;
    }
    Ok(())
}

// Copies the data of the volume this one moves from, or of the backup it is
// filled from, then publishes it as this worker's allocation.
pub(crate) async fn import<F, Fut>(root: &Path, volume: &Volume, mut request: F) -> Result<()>
where
    F: FnMut(Part, u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>>>,
{
    let source = match volume.source {
        Some(Source::Volume { id }) => Some(id),
        Some(Source::Backup { .. }) => None,
        None => return Err(Error::internal("an imported volume names no source")),
    };
    let folder = volume_directory(root, volume.id);
    let data = folder.join(DATA);
    if !tokio::task::block_in_place(|| data.try_exists())? {
        let bytes = request(Part::Manifest, 0).await?;
        let manifest = accept(source, volume.spec.size_mib, &bytes)?;
        let stage = root.join("volumes").join(format!(".{}.import", volume.id));
        let staged = tokio::task::block_in_place(|| {
            Staging::create(stage, vec![(DATA.to_owned(), manifest.data)])
        })?;
        pull(&staged, &mut request).await?;
        tokio::task::block_in_place(|| -> Result<()> {
            capsid_host::private_directory(&folder)?;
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

// A copy of a volume's data that this host made for a backup, waiting to be
// uploaded.
fn capture_path(root: &Path, backup: BackupId) -> PathBuf {
    backup_staging(root, backup, "capture")
}

// Copies the volume's data into the capture directory. The caller makes sure
// nothing writes the volume meanwhile.
pub(crate) fn capture(root: &Path, volume: &Volume, backup: BackupId) -> Result<()> {
    let folder = capture_path(root, backup);
    fs::remove_dir_all(&folder).ignore_not_found()?;
    capsid_host::private_directory(&backups(root))?;
    capsid_host::private_directory(&folder)?;
    let source = fs::File::open(volume_directory(root, volume.id).join(DATA))?;
    let target = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(folder.join(DATA))?;
    capsid_host::clone_file(&source, &target)?;
    target.sync_all()?;
    Ok(())
}

pub(crate) fn captured(root: &Path, backup: BackupId) -> bool {
    capture_path(root, backup).join(DATA).is_file()
}

// Sends a captured backup to the controllers.
pub(crate) async fn upload_backup<F, Fut>(
    root: &Path,
    volume: &Volume,
    backup: BackupId,
    send: F,
) -> Result<()>
where
    F: FnMut(Step) -> Fut,
    Fut: Future<Output = Result<bool>>,
{
    let folder = capture_path(root, backup);
    let data = tokio::task::block_in_place(|| inspect_artifact(&folder.join(DATA)))?;
    let manifest = Manifest {
        version: versions::STATE_RECORD,
        id: volume.id,
        attempt: volume.attempt,
        data: data.clone(),
    };
    let bytes = serde_json::to_vec(&manifest)?;
    send_upload(&folder, bytes, vec![(DATA.to_owned(), data)], send).await?;
    tokio::task::block_in_place(|| fs::remove_dir_all(&folder).ignore_not_found())?;
    Ok(())
}

// Publishes a backup captured on the controller's own host.
pub(crate) fn publish_capture(root: &Path, volume: &Volume, backup: BackupId) -> Result<()> {
    let folder = capture_path(root, backup);
    let data = inspect_artifact(&folder.join(DATA))?;
    let manifest = Manifest {
        version: versions::STATE_RECORD,
        id: volume.id,
        attempt: volume.attempt,
        data,
    };
    capsid_host::atomic_json(&folder.join(MANIFEST), &manifest)?;
    let target = backup_directory(root, backup);
    fs::remove_dir_all(&target).ignore_not_found()?;
    capsid_host::rename_durable(&folder, &target)?;
    Ok(())
}

// Applies one upload step of a backup on the controller and answers whether
// the backup is now published there.
pub(crate) fn receive_backup(root: &Path, backup: &Backup, step: Step) -> Result<bool> {
    if backup_present(root, backup.id) {
        return Ok(true);
    }

    let published = receive_upload(
        backup_staging(root, backup.id, "receive"),
        &backup_directory(root, backup.id),
        step,
        |bytes| {
            let manifest = accept(Some(backup.volume), backup.spec.size_mib, bytes)?;
            Ok(vec![(DATA.to_owned(), manifest.data)])
        },
    )?;
    Ok(published.is_some())
}

pub(crate) fn backup_present(root: &Path, id: BackupId) -> bool {
    backup_directory(root, id).join(MANIFEST).is_file()
}

pub(crate) fn discard_backup(root: &Path, id: BackupId) -> Result<()> {
    for path in [
        backup_directory(root, id),
        backup_staging(root, id, "receive"),
        backup_staging(root, id, "fetch"),
        backup_staging(root, id, "capture"),
    ] {
        fs::remove_dir_all(path).ignore_not_found()?;
    }
    Ok(())
}

// Drops the files of backups that no longer have a record.
pub(crate) fn sweep_backups(root: &Path, records: &[Backup]) -> Result<()> {
    for id in present_backups(root)? {
        if !records.iter().any(|record| record.id == id) {
            discard_backup(root, id)?;
        }
    }
    Ok(())
}

fn present_backups(root: &Path) -> Result<Vec<BackupId>> {
    let entries = match fs::read_dir(backups(root)) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut found = Vec::new();
    for entry in entries {
        let name = entry?.file_name();
        if let Some(id) = name.to_str().and_then(|name| name.parse().ok()) {
            found.push(id);
        }
    }
    Ok(found)
}

// Fills a volume of the controller's own host from a backup it holds.
pub(crate) fn restore_local(root: &Path, volume: &Volume, backup: BackupId) -> Result<()> {
    let folder = volume_directory(root, volume.id);
    let data = folder.join(DATA);
    if !data.try_exists()? {
        let staged = folder.join("restore.ext4");
        fs::remove_file(&staged).ignore_not_found()?;
        let source = fs::File::open(backup_directory(root, backup).join(DATA))?;
        let target = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&staged)?;
        capsid_host::clone_file(&source, &target)?;
        target.sync_all()?;
        capsid_host::rename_durable(&staged, &data)?;
    }
    provision::publish_import(root, volume)
}

// Copies a backup that another controller holds.
pub(crate) async fn fetch_backup<F, Fut>(root: &Path, backup: &Backup, mut request: F) -> Result<()>
where
    F: FnMut(Part, u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>>>,
{
    let bytes = request(Part::Manifest, 0).await?;
    let manifest = accept(Some(backup.volume), backup.spec.size_mib, &bytes)?;
    let staged = tokio::task::block_in_place(|| {
        Staging::create(
            backup_staging(root, backup.id, "fetch"),
            vec![(DATA.to_owned(), manifest.data)],
        )
    })?;
    pull(&staged, &mut request).await?;
    tokio::task::block_in_place(|| {
        staged.publish(&backup_directory(root, backup.id), &[(MANIFEST, &bytes)])
    })
}
