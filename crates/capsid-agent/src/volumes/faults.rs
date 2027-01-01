use std::{ffi::CStr, fs, path::Path};

use capsid_core::units::{GIB, KIB};
use capsid_guest::{Error, Result};
use capsid_protocol::volume::Fault;
use rustix::{
    fs::{FallocateFlags, Mode, OFlags, fallocate, open, openat, syncfs},
    io::Errno,
    mount::{MountFlags, mount_remount},
};

use super::{MOUNT_FLAGS, Mounted, mapping_name, visible};
use crate::{crypt, platform};

// The kernel writes nothing back after a while, and only once hardly any memory
// is left for files.
const WRITEBACK: [(&str, &str); 3] = [
    ("/proc/sys/vm/dirty_writeback_centisecs", "0"),
    ("/proc/sys/vm/dirty_ratio", "100"),
    ("/proc/sys/vm/dirty_background_ratio", "99"),
];

// How many seconds ext4 waits before it writes the names and sizes of files that
// no program syncs, instead of 5.
const COMMIT_RARELY: &CStr = c"commit=86400";

// How much of the free space is taken at once, at first and at last.
const MOST_BYTES: u64 = GIB;

const LEAST_BYTES: u64 = 4 * KIB;

pub(crate) fn apply(volumes: Option<&mut Mounted>, fault: Fault) -> Result<()> {
    match (fault, volumes) {
        (Fault::HoldWrites, volumes) => hold_writes(volumes.as_deref()),
        (Fault::Fail { device }, Some(volumes)) => volumes.fail(device),
        (Fault::Fill { device }, Some(volumes)) => volumes.fill(device),
        (Fault::Free { device }, Some(volumes)) => {
            volumes.fillers.remove(&device);
            Ok(())
        }
        (_, None) => Err(Error::not_found("no volume is mounted")),
    }
}

// From here on the disks get only what programs sync. What was written before is
// there: a journal that is open now would be written in a few seconds.
fn hold_writes(volumes: Option<&Mounted>) -> Result<()> {
    for (setting, value) in WRITEBACK {
        fs::write(setting, value)?;
    }

    hold_commits(platform::data_root(), MountFlags::empty())?;
    let bindings = volumes.map_or_default(|volumes| volumes.layout.volumes.as_slice());
    for binding in bindings.iter().filter(|binding| !binding.read_only) {
        hold_commits(&visible(&binding.target), MOUNT_FLAGS)?;
    }
    Ok(())
}

fn hold_commits(mounted: &Path, flags: MountFlags) -> Result<()> {
    mount_remount(mounted, flags, COMMIT_RARELY)?;
    syncfs(open(
        mounted,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )?)?;
    Ok(())
}

impl Mounted {
    fn fail(&self, device: u8) -> Result<()> {
        self.writable_root(device)?;
        crypt::fail(&mapping_name(device))
    }

    // Takes the free space with a file that has no name, so that no program sees
    // it, and the next mount frees it if this VM ends first.
    fn fill(&mut self, device: u8) -> Result<()> {
        if self.fillers.contains_key(&device) {
            return Ok(());
        }

        let filler = openat(
            self.writable_root(device)?,
            ".",
            OFlags::TMPFILE | OFlags::WRONLY | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )?;
        let (mut taken, mut next) = (0, MOST_BYTES);
        while next >= LEAST_BYTES {
            match fallocate(&filler, FallocateFlags::empty(), taken, next) {
                Ok(()) => taken += next,
                Err(Errno::NOSPC) => next /= 2,
                Err(error) => return Err(error.into()),
            }
        }

        self.fillers.insert(device, filler);
        Ok(())
    }
}
