use std::{
    collections::BTreeMap,
    ffi::c_int,
    fs,
    os::{fd::AsRawFd, unix::fs::FileTypeExt},
    path::PathBuf,
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

use capsid_guest::{Error, Result};
use capsid_protocol::volume::{Mount, validate_mounts};
use nix::mount::{MntFlags, MsFlags, mount, umount2};
use rustix::{
    fs::{Mode, OFlags},
    ioctl::{Opcode, Updater, ioctl, opcode},
};

use crate::platform;

const UNMOUNT_TIMEOUT: Duration = Duration::from_secs(2);

const UNMOUNT_RETRY: Duration = Duration::from_millis(20);

const FIFREEZE: Opcode = opcode::read_write::<c_int>(b'X', 119);

const FITHAW: Opcode = opcode::read_write::<c_int>(b'X', 120);

pub(crate) struct Mounted {
    pub bindings: Vec<Mount>,
    roots: Vec<fs::File>,
    // Frozen devices and the freeze each belongs to, so a deadline thaws
    // only the freeze that set it.
    frozen: Arc<Mutex<BTreeMap<u8, u64>>>,
    freezes: u64,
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
                return Err(Error::Invalid("attached volume is not a block device"));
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
    Ok(Mounted {
        bindings,
        roots,
        frozen: Arc::default(),
        freezes: 0,
    })
}

#[expect(
    unsafe_code,
    reason = "FIFREEZE and FITHAW have no safe wrapper in rustix or nix"
)]
fn set_frozen(root: &fs::File, frozen: bool) -> rustix::io::Result<()> {
    let mut ignored: c_int = 0;
    // SAFETY: both opcodes take a pointer to an int, which the kernel does not
    // read; `ignored` outlives the call.
    unsafe {
        if frozen {
            ioctl(root, Updater::<FIFREEZE, c_int>::new(&mut ignored))
        } else {
            ioctl(root, Updater::<FITHAW, c_int>::new(&mut ignored))
        }
    }
}

impl Mounted {
    fn writable_root(&self, device: u8) -> Result<&fs::File> {
        let index = self
            .bindings
            .iter()
            .position(|binding| binding.device == device)
            .ok_or(Error::NotFound("no volume is mounted from that device"))?;
        if self.bindings[index].read_only {
            return Err(Error::Invalid("a read-only volume cannot be frozen"));
        }
        self.roots
            .get(index)
            .ok_or(Error::NotFound("the volume is no longer mounted"))
    }

    pub(crate) fn freeze(&mut self, device: u8, thaw_after: Duration) -> Result<()> {
        let root = self.writable_root(device)?.try_clone()?;
        let mut frozen = capsid_guest::lock(&self.frozen);
        if frozen.contains_key(&device) {
            return Ok(());
        }

        rustix::fs::syncfs(&root)?;
        set_frozen(&root, true)?;
        self.freezes += 1;
        let freeze = self.freezes;
        frozen.insert(device, freeze);
        drop(frozen);
        // A host that never thaws, such as one that crashed mid-copy, must not
        // leave the guest's writes blocked.
        let shared = Arc::clone(&self.frozen);
        thread::spawn(move || {
            thread::sleep(thaw_after);
            let mut frozen = capsid_guest::lock(&shared);
            if frozen.get(&device) == Some(&freeze) {
                let _ = set_frozen(&root, false);
                frozen.remove(&device);
            }
        });
        Ok(())
    }

    // Fails when the volume was not frozen, such as after its deadline
    // thawed it, so that the host discards a copy it made meanwhile.
    pub(crate) fn thaw(&mut self, device: u8) -> Result<()> {
        let root = self.writable_root(device)?;
        let mut frozen = capsid_guest::lock(&self.frozen);
        if frozen.remove(&device).is_none() {
            return Err(Error::Conflict("the volume was not frozen"));
        }

        set_frozen(root, false)?;
        Ok(())
    }

    pub(crate) fn unmount(&mut self) -> Result<()> {
        let devices: Vec<u8> = capsid_guest::lock(&self.frozen).keys().copied().collect();
        for device in devices {
            self.thaw(device)?;
        }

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
                        return Err(Error::Unmount {
                            target,
                            source: error,
                        });
                    }
                }
            }
        }
        Ok(())
    }
}
