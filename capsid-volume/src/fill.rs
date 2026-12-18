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
    let file = capsid_host::clone_private(source, &stage, Some(capacity))?;
    // A copy without reflinks leaves holes, which a published volume has none of.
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
    if input.metadata()?.len() != size {
        return Err(Error::conflict(
            "the volume is not the size its checkpoint holds",
        ));
    }

    target.set_len(0)?;
    capsid_host::clone_file(&input, &target)?;
    disk::reserve(&target, size, "volume backing")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use capsid_model::AttemptId;

    use super::*;

    #[test]
    fn test_a_fill_publishes_a_copy_and_an_overwrite_keeps_the_published_file() -> Result {
        let directory = tempfile::tempdir()?;
        let root = StateRoot::new(directory.path());
        let source = directory.path().join("captured.ext4");
        let mut captured = vec![0_u8; usize::try_from(mib(1))?];
        captured[..5].copy_from_slice(b"first");
        fs::write(&source, &captured)?;
        let fill = Fill {
            volume: VolumeId::new(),
            attempt: AttemptId::new(),
            size_mib: 1,
        };
        super::fill(&root, &fill, RuntimeMode::Confined, &source)?;
        let data = root.volume(fill.volume).data();
        assert_eq!(fs::read(&data)?, captured);
        let published: Publication = capsid_host::read_json(&root.volume(fill.volume).ready())?;
        verify_publication(&root, fill.volume, fill.attempt, 1, &published)?;
        // A fill the restore asks for again finds the volume published.
        super::fill(
            &root,
            &fill,
            RuntimeMode::Confined,
            &directory.path().join("absent"),
        )?;

        captured[..5].copy_from_slice(b"again");
        fs::write(&source, &captured)?;
        fs::write(&data, vec![7_u8; captured.len()])?;
        let inode = fs::metadata(&data)?.ino();
        overwrite(&root, fill.volume, &source)?;
        assert_eq!(fs::read(&data)?, captured);
        assert_eq!(fs::metadata(&data)?.ino(), inode);
        verify_publication(&root, fill.volume, fill.attempt, 1, &published)?;

        fs::write(&source, b"short")?;
        assert!(overwrite(&root, fill.volume, &source).is_err());
        Ok(())
    }
}
