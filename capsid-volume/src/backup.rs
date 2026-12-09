use std::{fs, future::Future, path::PathBuf};

use capsid_attempt::SupervisorConfig;
use capsid_core::{IgnoreNotFound, files};
use capsid_disk::{Disk, DiskLease, Holder};
use capsid_error::{Error, Result};
use capsid_host::{Entries, MANIFEST, StateRoot};
use capsid_model::{
    BackupId,
    volume::{
        Volume,
        backup::{Backup, FREEZE_MS},
    },
};
use capsid_protocol::{GuestAction, GuestResult};
use capsid_runtime::{Channel, RuntimeConfig, label};
use capsid_transfer::{Part, Retention, StagingPurpose, Step, staging_path};
use tokio::task;

use crate::{
    conversion::to_u8,
    provision,
    transfer::{DATA, Manifest, accept, read_from, send},
};

// Where a backup's data is copied before it is uploaded or published.
fn capture_folder(root: &StateRoot, backup: BackupId) -> PathBuf {
    staging_path(&root.volume_backup(backup), StagingPurpose::Capture)
}

// Copies a volume's data for a backup. A volume nothing runs with is copied
// under its lease lock, which keeps an instance from starting with it; one
// that a running Firecracker guest mounts is frozen in the guest while it is
// copied.
pub fn capture(root: &StateRoot, volume: &Volume, backup: BackupId) -> Result<()> {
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

    let device = to_u8(index, "volume device index")?;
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
fn copy_data(root: &StateRoot, volume: &Volume, backup: BackupId) -> Result<()> {
    let folder = capture_folder(root, backup);
    fs::remove_dir_all(&folder).ignore_not_found()?;
    files::private_directory(&root.volume_backups())?;
    files::private_directory(&folder)?;
    capsid_host::clone_private(&root.volume(volume.id).data(), &folder.join(DATA), None)?
        .sync_all()?;
    Ok(())
}

pub fn captured(root: &StateRoot, backup: BackupId) -> bool {
    capture_folder(root, backup).join(DATA).is_file()
}

// Sends a captured backup to the controllers.
pub async fn upload<F, Fut>(
    root: &StateRoot,
    volume: &Volume,
    backup: BackupId,
    upload: F,
) -> Result<()>
where
    F: FnMut(Step) -> Fut,
    Fut: Future<Output = Result<bool>>,
{
    let folder = capture_folder(root, backup);
    send(&folder, volume, upload).await?;
    task::block_in_place(|| fs::remove_dir_all(&folder).ignore_not_found())?;
    Ok(())
}

// Publishes a backup captured on the controller's own host.
pub fn publish_capture(root: &StateRoot, volume: &Volume, backup: BackupId) -> Result<()> {
    let folder = capture_folder(root, backup);
    capsid_host::atomic_json(
        &folder.join(MANIFEST),
        &Manifest::inspect(volume, &folder.join(DATA))?,
    )?;
    let target = root.volume_backup(backup);
    fs::remove_dir_all(&target).ignore_not_found()?;
    capsid_host::rename_durable(&folder, &target)?;
    Ok(())
}

// Applies one upload step of a backup on the controller and answers whether
// the backup is now published there.
pub fn receive(root: &StateRoot, backup: &Backup, step: Step) -> Result<bool> {
    capsid_transfer::receive(&root.volume_backup(backup.id), step, |bytes| {
        accept(Some(backup.volume), backup.spec.size_mib, bytes)
    })
}

pub fn read(root: &StateRoot, id: BackupId, part: &Part, offset: u64) -> Result<Vec<u8>> {
    read_from(&root.volume_backup(id), part, offset)
}

pub fn present(root: &StateRoot, id: BackupId) -> bool {
    capsid_transfer::present(&root.volume_backup(id))
}

pub fn discard(root: &StateRoot, id: BackupId) -> Result<()> {
    capsid_transfer::discard(&root.volume_backup(id))
}

// Drops the files of backups that no longer have a record.
pub fn sweep(root: &StateRoot, records: &[Backup]) -> Result<()> {
    for (id, _) in capsid_host::named_entries::<BackupId>(&root.volume_backups(), Entries::Skip)? {
        if !records.iter().any(|record| record.id == id) {
            discard(root, id)?;
        }
    }
    Ok(())
}

// Fills a volume of the controller's own host from a backup it holds.
pub fn restore_local(root: &StateRoot, volume: &Volume, backup: BackupId) -> Result<()> {
    let folder = root.volume(volume.id);
    let data = folder.data();
    if !data.try_exists()? {
        let staged = folder.restore_staging();
        fs::remove_file(&staged).ignore_not_found()?;
        capsid_host::clone_private(&root.volume_backup(backup).data(), &staged, None)?
            .sync_all()?;
        capsid_host::rename_durable(&staged, &data)?;
    }
    provision::publish_import(root, volume)
}

// Copies a backup that another controller holds.
pub async fn fetch<F, Fut>(root: &StateRoot, backup: &Backup, request: F) -> Result<()>
where
    F: FnMut(Part, u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>>>,
{
    let target = root.volume_backup(backup.id);
    capsid_transfer::fetch(
        staging_path(&target, StagingPurpose::Fetch),
        &target,
        Retention::Keep,
        |bytes| accept(Some(backup.volume), backup.spec.size_mib, bytes),
        request,
    )
    .await?;
    Ok(())
}
