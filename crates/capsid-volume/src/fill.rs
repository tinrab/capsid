use std::{
    fs::{self, File, OpenOptions},
    os::unix::fs::MetadataExt,
    path::Path,
};

use capsid_core::{IgnoreNotFound, files, units::mib};
use capsid_disk as disk;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{RuntimeMode, VolumeId, checkpoint::Fill};

use crate::provision::{Publication, verify_publication};

// Fills a fork's new volume with a copy of `source`, a volume of its
// checkpoint, and publishes it in place of a fresh filesystem. A fill that
// finds the volume published already did its work.
pub fn fill(root: &StateRoot, fill: &Fill, mode: RuntimeMode, source: &Path) -> Result<()> {
    let path = root.volume(fill.volume);
    if path.ready().try_exists()? {
        return Ok(());
    }

    files::private_directory(&path)?;
    let stage = path.staging();
    let data = path.data();
    fs::remove_file(&stage).ignore_not_found()?;
    let capacity = mib(fill.size_mib);
    let file = capsid_host::clone_private(source, &stage, None)?;
    if file.metadata()?.len() > capacity {
        return Err(Error::conflict(
            "the checkpoint holds more than the volume has room for",
        ));
    }

    // A copy without reflinks leaves holes, which a published volume has none of,
    // and the volume may be larger than the one that was captured.
    disk::reserve(&file, capacity, "volume backing")?;
    capsid_host::rename_durable(&stage, &data)?;
    if mode == RuntimeMode::Jailed {
        capsid_host::chown_nobody(&data)?;
    }

    let metadata = file.metadata()?;
    let publication = Publication {
        id: fill.volume,
        attempt: fill.attempt,
        device: metadata.dev(),
        inode: metadata.ino(),
        bytes: capacity,
    };
    verify_publication(root, fill.volume, fill.attempt, fill.size_mib, &publication)?;
    capsid_host::atomic_json(&path.ready(), &publication)?;
    Ok(())
}

// Writes `source` over a published volume's data in the same file, which its
// publication names, as a restore that rolls the volume back does.
pub fn overwrite(root: &StateRoot, volume: VolumeId, source: &Path) -> Result<()> {
    let target = OpenOptions::new()
        .write(true)
        .open(root.volume(volume).data())?;
    let input = File::open(source)?;
    let size = target.metadata()?.len();
    if input.metadata()?.len() > size {
        return Err(Error::conflict(
            "the volume is smaller than what its checkpoint holds",
        ));
    }

    target.set_len(0)?;
    capsid_host::clone_file(&input, &target)?;
    disk::reserve(&target, size, "volume backing")?;
    Ok(())
}
