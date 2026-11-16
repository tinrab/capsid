use std::{
    fs,
    os::{fd::AsRawFd, unix::fs::FileTypeExt},
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};

use cell_guest::{Error, Result};
use cell_protocol::volume::{Mount, validate_mounts};
use nix::mount::{MntFlags, MsFlags, mount, umount2};
use rustix::fs::{Mode, OFlags};

use crate::platform;

const UNMOUNT_TIMEOUT: Duration = Duration::from_secs(2);

const UNMOUNT_RETRY: Duration = Duration::from_millis(20);

pub(crate) struct Mounted {
    pub bindings: Vec<Mount>,
    roots: Vec<fs::File>,
}

pub(crate) fn configure(bindings: Vec<Mount>) -> Result<Mounted> {
    validate_mounts(&bindings)?;
    let root = rustix::fs::open(
        platform::application_root(),
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::empty(),
    )?;
    let mut targets = Vec::new();
    for binding in &bindings {
        let mut directory = root.try_clone()?;
        for component in binding.target.trim_start_matches('/').split('/') {
            match rustix::fs::mkdirat(&directory, component, Mode::from_raw_mode(0o755)) {
                Ok(()) | Err(rustix::io::Errno::EXIST) => {}
                Err(error) => return Err(error.into()),
            }

            directory = rustix::fs::openat(
                &directory,
                component,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
                Mode::empty(),
            )?;
        }

        targets.push(directory);
    }

    let mut mounted = Vec::<PathBuf>::new();
    let mut roots = Vec::new();
    let result = (|| {
        for (binding, target) in bindings.iter().zip(&targets) {
            let device = format!("/dev/vd{}", char::from(b'd' + binding.device));
            if !fs::symlink_metadata(&device)?.file_type().is_block_device() {
                return Err(Error::Rejected("attached volume is not a block device"));
            }

            let mut flags = MsFlags::MS_NODEV | MsFlags::MS_NOSUID;
            if binding.read_only {
                flags |= MsFlags::MS_RDONLY;
            }

            let pinned = PathBuf::from(format!("/proc/self/fd/{}", target.as_raw_fd()));
            mount(
                Some(device.as_str()),
                &pinned,
                Some("ext4"),
                flags,
                None::<&str>,
            )?;
            let visible = platform::application_root().join(binding.target.trim_start_matches('/'));
            mounted.push(visible.clone());
            roots.push(fs::File::from(rustix::fs::open(
                &visible,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
                Mode::empty(),
            )?));
        }
        Ok(())
    })();
    if let Err(error) = result {
        drop(roots);
        for target in mounted.into_iter().rev() {
            let _ = umount2(&target, MntFlags::empty());
        }
        return Err(error);
    }
    Ok(Mounted { bindings, roots })
}

impl Mounted {
    pub fn unmount(&mut self) -> Result<()> {
        while let Some(root) = self.roots.pop() {
            let target = fs::read_link(format!("/proc/self/fd/{}", root.as_raw_fd()))?;
            drop(root);
            let deadline = Instant::now() + UNMOUNT_TIMEOUT;
            loop {
                match umount2(&target, MntFlags::empty()) {
                    Ok(()) => break,
                    Err(nix::errno::Errno::EBUSY) if Instant::now() < deadline => {
                        thread::sleep(UNMOUNT_RETRY)
                    }
                    Err(error) => {
                        return Err(Error::Failed(format!(
                            "volume unmount {}: {error}",
                            target.display()
                        )));
                    }
                }
            }
        }
        Ok(())
    }
}
