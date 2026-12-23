use std::{
    fs,
    path::{Path, PathBuf},
};

use capsid_core::{IgnoreNotFound, files, units::MIB};
use capsid_host::StateRoot;
use capsid_image::remove_root;
use capsid_model::InstanceId;

use crate::{Error, Result};

// What a guest may have in its channel at once.
const MAX_CHANNEL_FILES: usize = 64;

const MAX_CHANNEL_BYTES: u64 = MIB;

// An empty channel for a new attempt, without what the last one left there.
pub(crate) fn reset_channel(state: &StateRoot, instance: InstanceId) -> Result<PathBuf> {
    let channel = state.instance(instance).channel();
    files::private_directory(&channel)?;
    clear(&channel)?;
    Ok(channel)
}

// Nothing else bounds what a guest writes to its channel, which is on the host's
// disk. The agent and the host put only sockets and a few small files there.
pub fn check_channel(state: &StateRoot, instance: InstanceId) -> Result<()> {
    let channel = state.instance(instance).channel();
    let Some(entries) = fs::read_dir(&channel).ignore_not_found()? else {
        return Ok(());
    };
    let mut bytes: u64 = 0;
    for (index, entry) in entries.enumerate() {
        let Some(metadata) = entry?.metadata().ignore_not_found()? else {
            continue;
        };
        bytes = bytes.saturating_add(metadata.len());
        if index >= MAX_CHANNEL_FILES || metadata.is_dir() || bytes > MAX_CHANNEL_BYTES {
            clear(&channel)?;
            return Err(Error::invalid(
                "the program filled the directory of the guest agent's sockets",
            ));
        }
    }
    Ok(())
}

// A guest can write to its channel, whatever its size.
fn clear(channel: &Path) -> Result<()> {
    for entry in fs::read_dir(channel)? {
        remove_root(&entry?.path())?;
    }
    Ok(())
}
