use std::time::Duration;

use capsid_attempt::{
    SupervisorConfig,
    keys::{self, Sealed},
};
use capsid_bundle as bundle;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{AttemptId, VolumeId, dataset};
use capsid_protocol::{
    GuestAction, GuestResult, GuestState,
    volume::{Bind, Encryption, Layout, Lower, Mount, Overlay, hidden_lower, hidden_output},
};
use capsid_runtime::{Channel, RuntimeConfig, label};

use crate::conversion::to_u8;

// The agent formats a new volume before it mounts it, which takes as long as
// the host's formatting of any other disk.
const MOUNT_TIMEOUT: Duration = Duration::from_secs(180);

// Bundles arrive before launch, so the application starts with its code.
pub(crate) fn stage_bundles(
    channel: &Channel,
    config: &SupervisorConfig,
    state: &StateRoot,
) -> Result<()> {
    if config.spec.bundles.is_empty() {
        return Ok(());
    }

    match channel.request(
        config.attempt,
        label::BUNDLE_STAGING,
        GuestAction::StageFiles {
            user: config.spec.process.user.clone(),
        },
    )? {
        GuestResult::State {
            state: GuestState::Ready,
        } => {}
        GuestResult::Error { category, message } => return Err(Error::failure(category, message)),
        _ => {
            return Err(Error::internal(
                "unexpected guest file staging acknowledgement",
            ));
        }
    }

    for mount in &config.spec.bundles {
        bundle::deliver(channel, config.attempt, state, mount)?;
    }
    Ok(())
}

pub(crate) fn configure_volumes(
    channel: &Channel,
    config: &SupervisorConfig,
    state: &StateRoot,
) -> Result<()> {
    let layout = match &config.runtime {
        RuntimeConfig::Firecracker(_) => vm_layout(config, state)?,
        RuntimeConfig::Gvisor(_) => container_layout(&config.spec.datasets),
        // Docker mounts volumes and datasets itself, and the host runtime has
        // none.
        RuntimeConfig::Docker(_) | RuntimeConfig::Host(_) => return Ok(()),
    };
    if layout.is_empty() {
        return Ok(());
    }

    match channel.request_timeout(
        config.attempt,
        label::VOLUME_MOUNTS,
        GuestAction::MountVolumes { layout },
        MOUNT_TIMEOUT,
    )? {
        GuestResult::State {
            state: GuestState::Ready,
        } => Ok(()),
        GuestResult::Error { category, message } => Err(Error::failure(category, message)),
        _ => Err(Error::internal(
            "unexpected guest volume mount acknowledgement",
        )),
    }
}

// The drives follow the boot order: volumes, then the versions it reads. A
// writable version is an overlay on its drive; a new version is a directory.
fn vm_layout(config: &SupervisorConfig, state: &StateRoot) -> Result<Layout> {
    let mut layout = Layout::default();
    let mut device = 0;
    for mount in &config.spec.mounts {
        layout.mounts.push(Mount {
            device: to_u8(device, "guest drive index")?,
            target: mount.target.clone(),
            read_only: mount.read_only,
            encryption: Some(encryption(state, config.attempt, mount.volume)?),
        });
        device += 1;
    }

    for mount in &config.spec.datasets {
        if mount.writes() {
            layout.outputs.push(mount.target.clone());
            continue;
        }

        let drive = to_u8(device, "guest drive index")?;
        device += 1;
        if mount.writable {
            layout.overlays.push(Overlay {
                lower: Lower::Drive(drive),
                target: mount.target.clone(),
            });
        } else {
            layout.mounts.push(Mount {
                device: drive,
                target: mount.target.clone(),
                read_only: true,
                encryption: None,
            });
        }
    }
    Ok(layout)
}

// A VM's volume is encrypted under a key that the worker handed over, made
// from the volume's key.
fn encryption(state: &StateRoot, attempt: AttemptId, volume: VolumeId) -> Result<Encryption> {
    let key = keys::handed_over(state, attempt, Sealed::Volume(volume))?;
    Ok(Encryption {
        key: key.volume_cipher_key()?.to_vec(),
        format: capsid_volume::filesystem(state, volume)?,
    })
}

// gVisor binds volumes and datasets itself. A writable version and a new one
// inside it are bound out of view, for the agent to lay the overlay and bind
// the new version into it.
fn container_layout(datasets: &[dataset::Mount]) -> Layout {
    let mut layout = Layout::default();
    let hidden = datasets
        .iter()
        .enumerate()
        .filter(|(_, mount)| mount.hidden(datasets));
    for (index, mount) in hidden {
        if mount.writable {
            layout.overlays.push(Overlay {
                lower: Lower::Bound(hidden_lower(index)),
                target: mount.target.clone(),
            });
        } else {
            layout.binds.push(Bind {
                source: hidden_output(index),
                target: mount.target.clone(),
            });
        }
    }
    layout
}
