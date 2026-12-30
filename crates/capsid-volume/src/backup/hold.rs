use std::time::Duration;

use capsid_attempt::SupervisorConfig;
use capsid_core::{Scratch, poll_until};
use capsid_disk::{Disk, DiskLease, Holder};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, BackupId,
    volume::{Volume, backup::FREEZE_MS},
};
use capsid_protocol::{GuestAction, GuestResult};
use capsid_runtime::{
    Channel, RuntimeConfig,
    gvisor::{Sandbox, StillRequest, StillResult},
    label,
};

use crate::conversion::to_u8;

// How long the launcher of a sandbox may take to let its volume stand still.
const FREEZE_TIMEOUT: Duration = Duration::from_secs(10);

const FREEZE_POLL_INTERVAL: Duration = Duration::from_millis(10);

// Runs `take` while nothing writes to the volume. The lease lock keeps an
// instance from starting with one that nothing mounts, and the filesystem of
// one that a sandbox writes stands still.
pub(crate) fn hold<T>(
    root: &StateRoot,
    volume: &Volume,
    backup: BackupId,
    take: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let disk = Disk::Volume(volume.id);
    // A running VM's supervisor holds the lease lock for the VM's life.
    let holder = match DiskLease::locked(root, disk) {
        Ok(lease) => {
            if lease.holder(root)? == Holder::Free {
                return take();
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

    let config = SupervisorConfig::load(root, attempt)?;
    let mount = config
        .spec
        .mounts
        .iter()
        .position(|mount| mount.volume == volume.id)
        .ok_or_else(|| Error::busy("the instance holding the volume does not mount it"))?;
    let taken = match &config.runtime {
        // A read-only mount has no writes to settle.
        _ if config.spec.mounts[mount].read_only => take()?,
        RuntimeConfig::Firecracker(_) => {
            hold_guest(&Channel::of(root, &config.launch()), attempt, mount, take)?
        }
        RuntimeConfig::Gvisor(gvisor) => {
            let sandbox = Sandbox::of(root, &config.launch(), gvisor);
            hold_sandbox(&sandbox, backup, mount, take)?
        }
        RuntimeConfig::Docker(_) | RuntimeConfig::Host(_) => {
            return Err(Error::unsupported(
                "a volume of this runtime cannot be backed up",
            ));
        }
    };
    if DiskLease::observe(root, disk)? != Holder::Attempt(attempt) {
        return Err(Error::busy(
            "the instance holding the volume changed during the copy",
        ));
    }
    Ok(taken)
}

fn hold_guest<T>(
    channel: &Channel,
    attempt: AttemptId,
    mount: usize,
    take: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let device = to_u8(mount, "volume device index")?;
    expect_state(channel.request(
        attempt,
        label::VOLUME_FREEZE,
        GuestAction::FreezeVolume {
            device,
            thaw_after_ms: FREEZE_MS,
        },
    )?)?;
    let taken = take();
    let thawed = channel
        .request(
            attempt,
            label::VOLUME_THAW,
            GuestAction::ThawVolume { device },
        )
        .map_err(Error::from)
        .and_then(expect_state);
    let taken = taken?;
    // One that the guest thawed meanwhile, after its deadline, may be torn.
    thawed?;
    Ok(taken)
}

fn expect_state(result: GuestResult) -> Result<()> {
    match result {
        GuestResult::State { .. } => Ok(()),
        _ => Err(Error::unexpected_reply("the guest agent")),
    }
}

// The launcher of a gVisor sandbox, which mounts its volumes, does the same.
fn hold_sandbox<T>(
    sandbox: &Sandbox,
    backup: BackupId,
    mount: usize,
    take: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let path = sandbox.still_request();
    // The volume goes on once this file is gone.
    let _asked = Scratch::new(&path);
    let request = StillRequest {
        id: backup.as_uuid(),
        volume: mount,
        most_ms: FREEZE_MS,
    };
    capsid_host::atomic_json(&path, &request)?;
    let answer = || -> Result<Option<StillResult>> {
        let answer: Option<StillResult> = capsid_host::read_json_optional(&sandbox.still_result())?;
        Ok(answer.filter(|answer| answer.id == request.id))
    };
    let answered = poll_until(FREEZE_TIMEOUT, FREEZE_POLL_INTERVAL, &answer)?
        .ok_or_else(|| Error::busy("the sandbox didn't let its volume stand still"))?;
    if let Some(error) = answered.error {
        return Err(Error::internal(error));
    }

    let taken = take()?;
    if answer()?.is_none() {
        return Err(Error::timed_out(
            "the volume is too large to be read while its sandbox waits",
        ));
    }
    Ok(taken)
}
