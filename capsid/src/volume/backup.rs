use std::path::Path;

use capsid_host::StateLayout;
use capsid_model::{
    BackupId, Category,
    volume::{Volume, backup::FREEZE_MS},
};
use capsid_protocol::{GuestAction, GuestResult};
use capsid_vmm::{Channel, RuntimeConfig, label};

use capsid_disk::{Disk, DiskLease, Holder};
use crate::transfer::volume as transfer;
use capsid_attempt::SupervisorConfig;
use capsid_error::{Error, Result};

// Copies a volume's data for a backup. A volume nothing runs with is copied
// under its lease lock, which keeps an instance from starting with it; one
// that a running Firecracker guest mounts is frozen in the guest while it is
// copied.
pub(crate) async fn capture(root: &Path, volume: &Volume, backup: BackupId) -> Result<()> {
    let root = root.to_owned();
    let volume = volume.clone();
    tokio::task::spawn_blocking(move || capture_blocking(&root, &volume, backup)).await?
}

pub(crate) fn capture_blocking(root: &Path, volume: &Volume, backup: BackupId) -> Result<()> {
    let disk = Disk::Volume(volume.id);
    // A running VM's supervisor holds the lease lock for the VM's life.
    let holder = match DiskLease::locked(root, disk) {
        Ok(lease) => {
            if lease.holder(root)? == Holder::Free {
                return transfer::capture(root, volume, backup);
            }

            drop(lease);
            DiskLease::observe(root, disk)?
        }
        Err(error) if error.category() == Category::Busy => DiskLease::observe(root, disk)?,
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
        return transfer::capture(root, volume, backup);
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
    let copied = transfer::capture(root, volume, backup);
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
        GuestResult::Error { message } => Err(Error::internal(message)),
        _ => Err(Error::internal(
            "unexpected guest volume freeze acknowledgement",
        )),
    }
}
