use std::{collections::BTreeMap, ffi::c_int, fs, os::{fd::OwnedFd, unix::fs::FileTypeExt}, path::{Path, PathBuf}, sync::{Arc, Mutex}, thread, time::Duration};

use capsid_core::{files, poll_until, sync::lock};
use capsid_guest::{Error, Result, files::fd_path};
use capsid_protocol::volume::{Mount, validate_mounts};
use rustix::{fs::{Mode, OFlags, fchmod, open, syncfs}, io::{self, Errno}, ioctl::{Opcode, Updater, ioctl, opcode}, mount::{MountFlags, UnmountFlags, mount, unmount}};

use crate::platform;

const UNMOUNT_TIMEOUT: Duration = Duration::from_secs(2);

const UNMOUNT_RETRY: Duration = Duration::from_millis(20);

const OUTPUT_MODE: u32 = 0o777;

const FIFREEZE: Opcode = opcode::read_write::<c_int>(b'X', 119);

const FITHAW: Opcode = opcode::read_write::<c_int>(b'X', 120);

pub(crate) struct Mounted {
    pub bindings: Vec<Mount>,
    pub outputs: Vec<String>,
    roots: Vec<fs::File>,
    // Frozen devices and the freeze each belongs to, so a deadline thaws
    // only the freeze that set it.
    frozen: Arc<Mutex<BTreeMap<u8, u64>>>,
    freezes: u64,
}

pub(crate) fn configure(bindings: Vec<Mount>, outputs: Vec<String>) -> Result<Mounted> {
    validate_mounts(&bindings, &outputs)?;
    let root = open(
        platform::application_root(),
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::empty(),
    )?;
    let mut targets = Vec::new();
    for binding in &bindings {
        let mut directory = root.try_clone()?;
        for component in binding.target.trim_start_matches('/').split('/') {
            files::ensure_directory_at(&directory, component, 0o755)?;
            directory = files::directory_at(&directory, component)?;
        }

        targets.push(directory);
    }

    let mut mounted = Vec::<PathBuf>::new();
    let mut roots = Vec::new();
    let result = (|| {
        for (binding, target) in bindings.iter().zip(&targets) {
            let device = format!("/dev/vd{}", char::from(b'd' + binding.device));
            if !fs::symlink_metadata(&device)?.file_type().is_block_device() {
                return Err(Error::invalid("attached volume is not a block device"));
            }

            let mut flags = MountFlags::NODEV | MountFlags::NOSUID;
            if binding.read_only {
                flags |= MountFlags::RDONLY;
            }

            let pinned = fd_path(target);
            mount(device.as_str(), &pinned, "ext4", flags, None)?;
            let visible = platform::application_root().join(binding.target.trim_start_matches('/'));
            mounted.push(visible.clone());
            roots.push(fs::File::from(open(
                &visible,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
                Mode::empty(),
            )?));
        }

        for output in &outputs {
            make_output(&root, output)?;
        }
        Ok(())
    })();
    if let Err(error) = result {
        drop(roots);
        for target in mounted.into_iter().rev() {
            let _ = unmount(&target, UnmountFlags::empty());
        }
        return Err(error);
    }
    Ok(Mounted {
        bindings,
        outputs,
        roots,
        frozen: Arc::default(),
        freezes: 0,
    })
}

// An empty directory that any user of the application may write into, whose
// files become a new version of a dataset when the application succeeds.
fn make_output(root: &OwnedFd, target: &str) -> Result<()> {
    let mut directory = root.try_clone()?;
    for component in target.trim_start_matches('/').split('/') {
        files::ensure_directory_at(&directory, component, 0o755)?;
        directory = files::directory_at(&directory, component)?;
    }

    fchmod(&directory, Mode::from_raw_mode(OUTPUT_MODE))?;
    Ok(())
}

#[expect(
    unsafe_code,
    reason = "FIFREEZE and FITHAW have no safe wrapper in rustix or nix"
)]
fn set_frozen(root: &fs::File, frozen: bool) -> io::Result<()> {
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
            .ok_or_else(|| Error::not_found("no volume is mounted from that device"))?;
        if self.bindings[index].read_only {
            return Err(Error::invalid("a read-only volume cannot be frozen"));
        }
        self.roots
            .get(index)
            .ok_or_else(|| Error::not_found("the volume is no longer mounted"))
    }

    pub(crate) fn freeze(&mut self, device: u8, thaw_after: Duration) -> Result<()> {
        let root = self.writable_root(device)?.try_clone()?;
        let mut frozen = lock(&self.frozen);
        if frozen.contains_key(&device) {
            return Ok(());
        }

        syncfs(&root)?;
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
            let mut frozen = lock(&shared);
            if frozen.get(&device) == Some(&freeze) {
                let _ = set_frozen(&root, false);
                frozen.remove(&device);
            }
        });
        Ok(())
    }

    // Fails when the volume was not frozen, such as after its deadline
    // thawed it, so that the host discards a copy it made meanwhile.
    pub(crate) fn thaw(&self, device: u8) -> Result<()> {
        let root = self.writable_root(device)?;
        let mut frozen = lock(&self.frozen);
        if frozen.remove(&device).is_none() {
            return Err(Error::conflict("the volume was not frozen"));
        }

        set_frozen(root, false)?;
        Ok(())
    }

    pub(crate) fn unmount(&mut self) -> Result<()> {
        let devices: Vec<u8> = lock(&self.frozen).keys().copied().collect();
        for device in devices {
            self.thaw(device)?;
        }

        while let Some(root) = self.roots.pop() {
            let target = fs::read_link(fd_path(&root))?;
            drop(root);
            let unmounted = poll_until(UNMOUNT_TIMEOUT, UNMOUNT_RETRY, || {
                match unmount(&target, UnmountFlags::empty()) {
                    Ok(()) => Ok(Some(())),
                    Err(Errno::BUSY) => Ok(None),
                    Err(error) => Err(unmount_failure(&target, error)),
                }
            })?;
            if unmounted.is_none() {
                return Err(unmount_failure(&target, Errno::BUSY));
            }
        }
        Ok(())
    }
}

fn unmount_failure(target: &Path, error: Errno) -> Error {
    let message = format!("volume unmount at {} failed", target.display());
    // A volume still in use after the wait may unmount on a later try.
    let failure = if error == Errno::BUSY {
        Error::busy(message)
    } else {
        Error::internal(message)
    };
    failure.with_source(error)
}
