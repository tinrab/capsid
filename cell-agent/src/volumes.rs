use std::{
    fs, io,
    os::{fd::AsRawFd, unix::fs::FileTypeExt},
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};

use crate::platform;
use cell_protocol::volume::Mount;
use nix::mount::{MntFlags, MsFlags, mount, umount2};
use rustix::fs::{Mode, OFlags};

pub(super) struct Mounted {
    pub bindings: Vec<Mount>,
    roots: Vec<fs::File>,
}

pub(super) fn configure(bindings: Vec<Mount>) -> io::Result<Mounted> {
    Mount::validate_all(&bindings)?;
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
                return Err(io::Error::other("attached volume is not a block device"));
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
    /// Called only after file services close and all other guest processes are
    /// killed. Resolve moved mountpoints through pinned roots, then drop those
    /// descriptors before unmount so they do not make their own mount busy.
    pub fn unmount(&mut self) -> io::Result<()> {
        while let Some(root) = self.roots.pop() {
            let target = fs::read_link(format!("/proc/self/fd/{}", root.as_raw_fd()))?;
            drop(root);
            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                match umount2(&target, MntFlags::empty()) {
                    Ok(()) => break,
                    Err(nix::errno::Errno::EBUSY) if Instant::now() < deadline => {
                        thread::sleep(Duration::from_millis(20))
                    }
                    Err(error) => {
                        return Err(io::Error::other(format!(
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
