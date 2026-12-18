use capsid_attempt::SupervisorConfig;
use capsid_bundle as bundle;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_protocol::{GuestAction, GuestResult, GuestState, volume::Mount};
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
    // Docker and the gVisor launcher mount volumes and datasets themselves,
    // and the host runtime has none.
    if matches!(
        config.runtime,
        RuntimeConfig::Gvisor(_) | RuntimeConfig::Docker(_) | RuntimeConfig::Host(_)
    ) || config.spec.mounts.is_empty() && config.spec.datasets.is_empty()
    {
        return Ok(());
    }

    // The drives follow the boot order: volumes, then the versions it reads.
    let volumes = config
        .spec
        .mounts
        .iter()
        .map(|mount| (mount.target.clone(), mount.read_only));
    let read = config
        .spec
        .datasets
        .iter()
        .filter(|mount| !mount.writes())
        .map(|mount| (mount.target.clone(), true));
    let mounts = volumes
        .chain(read)
        .enumerate()
        .map(|(index, (target, read_only))| {
            Ok(Mount {
                device: to_u8(index, "guest drive index")?,
                target,
                read_only,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let outputs = config
        .spec
        .datasets
        .iter()
        .filter(|mount| mount.writes())
        .map(|mount| mount.target.clone())
        .collect();
    match channel.request(
        config.attempt,
        label::VOLUME_MOUNTS,
        GuestAction::MountVolumes { mounts, outputs },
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
