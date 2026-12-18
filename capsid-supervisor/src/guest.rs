use capsid_attempt::SupervisorConfig;
use capsid_bundle as bundle;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::dataset;
use capsid_protocol::{
    GuestAction, GuestResult, GuestState,
    volume::{Bind, Layout, Lower, Mount, Overlay, hidden_lower, hidden_output},
};
use capsid_runtime::{Channel, RuntimeConfig, label};

use crate::conversion::to_u8;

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

pub(crate) fn configure_volumes(channel: &Channel, config: &SupervisorConfig) -> Result<()> {
    let layout = match &config.runtime {
        RuntimeConfig::Firecracker(_) => vm_layout(config)?,
        RuntimeConfig::Gvisor(_) => container_layout(&config.spec.datasets),
        // Docker mounts volumes and datasets itself, and the host runtime has
        // none.
        RuntimeConfig::Docker(_) | RuntimeConfig::Host(_) => return Ok(()),
    };
    if layout.is_empty() {
        return Ok(());
    }

    match channel.request(
        config.attempt,
        label::VOLUME_MOUNTS,
        GuestAction::MountVolumes { layout },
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
fn vm_layout(config: &SupervisorConfig) -> Result<Layout> {
    let mut layout = Layout::default();
    let mut device = 0;
    for mount in &config.spec.mounts {
        layout.mounts.push(Mount {
            device: to_u8(device, "guest drive index")?,
            target: mount.target.clone(),
            read_only: mount.read_only,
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
            });
        }
    }
    Ok(layout)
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
