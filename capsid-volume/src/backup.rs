use std::{
    fs,
    future::Future,
    path::{Path, PathBuf},
};

use capsid_attempt::SupervisorConfig;
use capsid_core::{IgnoreNotFound, files};
use capsid_disk::{Disk, DiskLease, Holder};
use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_model::{
    BackupId,
    volume::{
        Volume,
        backup::{Backup, FREEZE_MS},
    },
};
use capsid_protocol::{GuestAction, GuestResult};
use capsid_runtime::{Channel, RuntimeConfig, label};
use capsid_transfer::{
    MANIFEST, Part, Staging, StagingPurpose, Step, pull, receive_upload, staging_path,
};

use crate::{
    DATA, provision,
    transfer::{Manifest, accept, files, read_from, send},
};

fn directory(root: &Path, id: BackupId) -> PathBuf {
    root.volume_backups().join(id.to_string())
}

fn staging(root: &Path, id: BackupId, purpose: StagingPurpose) -> PathBuf {
    staging_path(&root.volume_backups(), id, purpose)
}

// Copies a volume's data for a backup. A volume nothing runs with is copied
// under its lease lock, which keeps an instance from starting with it; one
// that a running Firecracker guest mounts is frozen in the guest while it is
// copied.
pub async fn capture(root: &Path, volume: &Volume, backup: BackupId) -> Result<()> {
    tokio::task::block_in_place(|| capture_blocking(root, volume, backup))
}

pub fn capture_blocking(root: &Path, volume: &Volume, backup: BackupId) -> Result<()> {
    let disk = Disk::Volume(volume.id);
    // A running VM's supervisor holds the lease lock for the VM's life.
    let holder = match DiskLease::locked(root, disk) {
        Ok(lease) => {
            if lease.holder(root)? == Holder::Free {
                return copy_data(root, volume, backup);
            }

            drop(lease);
            DiskLease::observe(root, disk)?
        }
        Err(error) if error.is_busy() => DiskLease::observe(root, disk)?,
        Err(error) => return Err(error),
    };
    let Holder::Attempt(attempt) = holder else {
        return Err(Error::busy(
            "an instance is starting or stopping with the volume",
        ));
    };

    let config: SupervisorConfig = capsid_host::read_json(&root.attempt(attempt).supervisor())?;
    if matches!(config.runtime, RuntimeConfig::Docker(_)) {
        return Err(Error::invalid(
            "a volume that a container mounts cannot be backed up",
        ));
    }

    let index = config
        .spec
        .mounts
        .iter()
        .position(|mount| mount.volume == volume.id)
        .ok_or_else(|| Error::busy("the instance holding the volume does not mount it"))?;
    let channel = Channel::of(root, &config.launch());
    // A read-only mount has no writes to settle.
    if config.spec.mounts[index].read_only {
        return copy_data(root, volume, backup);
    }

    let device = u8::try_from(index)?;
    expect_state(channel.request(
        attempt,
        label::VOLUME_FREEZE,
        GuestAction::FreezeVolume {
            device,
            thaw_after_ms: FREEZE_MS,
        },
    )?)?;
    let copied = copy_data(root, volume, backup);
    let thawed = channel
        .request(
            attempt,
            label::VOLUME_THAW,
            GuestAction::ThawVolume { device },
        )
        .map_err(Error::from)
        .and_then(expect_state);
    copied?;
    // A copy the guest thawed during, after its deadline, may be torn.
    thawed?;
    if DiskLease::observe(root, disk)? != Holder::Attempt(attempt) {
        return Err(Error::busy(
            "the instance holding the volume changed during the copy",
        ));
    }
    Ok(())
}

fn expect_state(result: GuestResult) -> Result<()> {
    match result {
        GuestResult::State { .. } => Ok(()),
        GuestResult::Error { category, message } => Err(Error::failure(category, message)),
        _ => Err(Error::internal(
            "unexpected guest volume freeze acknowledgement",
        )),
    }
}

// Copies the volume's data into the capture directory. The caller makes sure
// nothing writes the volume meanwhile.
fn copy_data(root: &Path, volume: &Volume, backup: BackupId) -> Result<()> {
    let folder = staging(root, backup, StagingPurpose::Capture);
    fs::remove_dir_all(&folder).ignore_not_found()?;
    files::private_directory(&root.volume_backups())?;
    files::private_directory(&folder)?;
    let source = fs::File::open(root.volume(volume.id).join(DATA))?;
    let target = capsid_host::create_private(&folder.join(DATA))?;
    capsid_host::clone_file(&source, &target)?;
    target.sync_all()?;
    Ok(())
}

pub fn captured(root: &Path, backup: BackupId) -> bool {
    staging(root, backup, StagingPurpose::Capture)
        .join(DATA)
        .is_file()
}

// Sends a captured backup to the controllers.
pub async fn upload<F, Fut>(root: &Path, volume: &Volume, backup: BackupId, upload: F) -> Result<()>
where
    F: FnMut(Step) -> Fut,
    Fut: Future<Output = Result<bool>>,
{
    let folder = staging(root, backup, StagingPurpose::Capture);
    send(&folder, volume, upload).await?;
    tokio::task::block_in_place(|| fs::remove_dir_all(&folder).ignore_not_found())?;
    Ok(())
}

// Publishes a backup captured on the controller's own host.
pub fn publish_capture(root: &Path, volume: &Volume, backup: BackupId) -> Result<()> {
    let folder = staging(root, backup, StagingPurpose::Capture);
    capsid_host::atomic_json(&folder.join(MANIFEST), &Manifest::inspect(volume, &folder)?)?;
    let target = directory(root, backup);
    fs::remove_dir_all(&target).ignore_not_found()?;
    capsid_host::rename_durable(&folder, &target)?;
    Ok(())
}

// Applies one upload step of a backup on the controller and answers whether
// the backup is now published there.
pub fn receive(root: &Path, backup: &Backup, step: Step) -> Result<bool> {
    if present(root, backup.id) {
        return Ok(true);
    }

    let published = receive_upload(
        staging(root, backup.id, StagingPurpose::Receive),
        &directory(root, backup.id),
        step,
        |bytes| {
            Ok(files(accept(
                Some(backup.volume),
                backup.spec.size_mib,
                bytes,
            )?))
        },
    )?;
    Ok(published.is_some())
}

pub fn read(root: &Path, id: BackupId, part: &Part, offset: u64) -> Result<Vec<u8>> {
    read_from(&directory(root, id), part, offset)
}

pub fn present(root: &Path, id: BackupId) -> bool {
    directory(root, id).join(MANIFEST).is_file()
}

pub fn discard(root: &Path, id: BackupId) -> Result<()> {
    for path in [
        directory(root, id),
        staging(root, id, StagingPurpose::Receive),
        staging(root, id, StagingPurpose::Fetch),
        staging(root, id, StagingPurpose::Capture),
    ] {
        fs::remove_dir_all(path).ignore_not_found()?;
    }
    Ok(())
}

// Drops the files of backups that no longer have a record.
pub fn sweep(root: &Path, records: &[Backup]) -> Result<()> {
    let Some(entries) = fs::read_dir(root.volume_backups()).ignore_not_found()? else {
        return Ok(());
    };
    for entry in entries {
        let name = entry?.file_name();
        let Some(id) = name.to_str().and_then(|name| name.parse::<BackupId>().ok()) else {
            continue;
        };
        if !records.iter().any(|record| record.id == id) {
            discard(root, id)?;
        }
    }
    Ok(())
}

// Fills a volume of the controller's own host from a backup it holds.
pub fn restore_local(root: &Path, volume: &Volume, backup: BackupId) -> Result<()> {
    let folder = root.volume(volume.id);
    let data = folder.join(DATA);
    if !data.try_exists()? {
        let staged = folder.join("restore.ext4");
        fs::remove_file(&staged).ignore_not_found()?;
        let source = fs::File::open(directory(root, backup).join(DATA))?;
        let target = capsid_host::create_private(&staged)?;
        capsid_host::clone_file(&source, &target)?;
        target.sync_all()?;
        capsid_host::rename_durable(&staged, &data)?;
    }
    provision::publish_import(root, volume)
}

// Copies a backup that another controller holds.
pub async fn fetch<F, Fut>(root: &Path, backup: &Backup, mut request: F) -> Result<()>
where
    F: FnMut(Part, u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>>>,
{
    let bytes = request(Part::Manifest, 0).await?;
    let manifest = accept(Some(backup.volume), backup.spec.size_mib, &bytes)?;
    let staged = tokio::task::block_in_place(|| {
        Staging::create(
            staging(root, backup.id, StagingPurpose::Fetch),
            files(manifest),
        )
    })?;
    pull(&staged, &mut request).await?;
    tokio::task::block_in_place(|| {
        staged.publish(&directory(root, backup.id), &[(MANIFEST, &bytes)])
    })
}
