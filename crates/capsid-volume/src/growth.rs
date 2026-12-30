use std::fs::{self, File, OpenOptions};

use capsid_core::{IgnoreNotFound, units::mib};
use capsid_disk as disk;
use capsid_error::Result;
use capsid_fault as fault;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, VolumeId,
    volume::{Growth, Volume},
};
use capsid_protocol::reason;

// Gives the file of a volume that `attempt` has claimed its new length, which
// the filesystem takes up once it is mounted. The sandbox starts without it if
// the disk has no room, and the worker reports why.
pub fn grow(root: &StateRoot, id: VolumeId, attempt: AttemptId, size_mib: u64) -> Result<()> {
    let path = root.volume(id);
    let file = OpenOptions::new().write(true).open(path.data())?;
    let held = file.metadata()?.len();
    let wanted = mib(size_mib);
    if held >= wanted {
        return Ok(());
    }

    fs::remove_file(path.growth_failed()).ignore_not_found()?;
    if let Err(error) = extend(&file, held, wanted) {
        capsid_host::atomic_json(&path.growth_failed(), &reason::of(&error))?;
    }

    fault::point(root, "volume_grown", attempt)?;
    Ok(())
}

fn extend(file: &File, held: u64, wanted: u64) -> Result<()> {
    if let Err(error) = disk::reserve(file, wanted, "volume backing") {
        // It may have got a part of the length.
        file.set_len(held)?;
        return Err(error);
    }
    Ok(())
}

// How far a volume that grows has come.
pub(crate) fn progress(root: &StateRoot, volume: &Volume) -> Result<Option<Growth>> {
    let path = root.volume(volume.id);
    if fs::metadata(path.data())?.len() >= mib(volume.spec.size_mib) {
        fs::remove_file(path.growth_failed()).ignore_not_found()?;
        return Ok(None);
    }

    let failure: Option<String> = capsid_host::read_json_optional(&path.growth_failed())?;
    Ok(volume.growing.as_ref().map(|growth| Growth {
        from_mib: growth.from_mib,
        error: failure.map(|reason| reason::truncate(&reason)),
    }))
}
