pub(crate) mod faults;

use std::{
    collections::BTreeMap,
    ffi::{CStr, CString, c_int},
    fs,
    io::Read,
    os::{fd::OwnedFd, unix::fs::FileTypeExt},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{Arc, Mutex},
    thread,
    time::Duration,
};

use capsid_core::{
    ErrorReport,
    files::{self, FilesystemUse},
    poll_until,
    sync::lock,
    units::{KIB, bytes_usize},
};
use capsid_guest::{Error, Result, files::fd_path};
use capsid_protocol::{
    boot::Platform,
    volume::{Dataset, Encryption, Layout, Lower, Mount, Overlay, Used},
};
use rustix::{
    fs::{Mode, OFlags, fchmod, open, syncfs},
    io::{self, Errno},
    ioctl::{Opcode, Updater, ioctl, opcode},
    mount::{MountFlags, UnmountFlags, mount, mount_bind, unmount},
};

use crate::{crypt, platform};

// A volume whose metadata is damaged takes no more writes, which would damage it
// further.
const ON_DAMAGE: &CStr = c"errors=remount-ro";

const MOUNT_FLAGS: MountFlags = MountFlags::NODEV.union(MountFlags::NOSUID);

const UNMOUNT_TIMEOUT: Duration = Duration::from_secs(2);

const UNMOUNT_INTERVAL: Duration = Duration::from_millis(20);

const OUTPUT_MODE: u32 = 0o777;

// Where a VM's writable datasets have their version mounted, out of the
// application's view.
const LOWER_ROOT: &str = "/run/datasets";

// Below the agent's data root: each overlay's upper and work directories.
const OVERLAYS: &str = "overlays";

// The static mke2fs and its settings on the runtime disk.
const MKE2FS: &str = "/sbin/mke2fs";

// The start of a drive, which holds only zeros until the agent formats it:
// the host allocates a volume without writing it, and after formatting the
// same bytes are ciphertext.
const BLANK_BYTES: usize = bytes_usize(4 * KIB);

const FIFREEZE: Opcode = opcode::read_write::<c_int>(b'X', 119);

const FITHAW: Opcode = opcode::read_write::<c_int>(b'X', 120);

pub(crate) struct Mounted {
    pub(crate) layout: Layout,

    roots: Vec<fs::File>,

    // The dm-crypt mappings under the volumes, removed once they unmount.
    mappings: Vec<String>,

    // Frozen devices and the freeze each belongs to, so a deadline thaws
    // only the freeze that set it.
    frozen: Arc<Mutex<BTreeMap<u8, u64>>>,

    freezes: u64,

    // What takes the free space of volumes, for a fault.
    fillers: BTreeMap<u8, OwnedFd>,
}

// Mounts what the layout names; a failure unmounts what it mounted.
pub(crate) fn configure(layout: Layout) -> Result<Mounted> {
    layout.validate()?;
    let root = application_root()?;
    let mut mounts = Mounts::default();
    if let Err(error) = mounts.add_all(&root, &layout) {
        mounts.undo();
        return Err(error);
    }
    Ok(Mounted {
        layout,
        roots: mounts.roots,
        mappings: mounts.mappings,
        frozen: Arc::default(),
        freezes: 0,
        fillers: BTreeMap::new(),
    })
}

// What `configure` has made so far, in order.
#[derive(Default)]
struct Mounts {
    targets: Vec<PathBuf>,

    // The mounted roots of the volumes, in the layout's order.
    roots: Vec<fs::File>,

    mappings: Vec<String>,
}

impl Mounts {
    // The volumes and read datasets, then the overlays of writable datasets,
    // then the binds into them, then the outputs.
    fn add_all(&mut self, root: &OwnedFd, layout: &Layout) -> Result<()> {
        for binding in &layout.volumes {
            self.add_volume(root, binding)?;
        }

        for dataset in &layout.datasets {
            self.add_dataset(root, dataset)?;
        }

        for (index, overlay) in layout.overlays.iter().enumerate() {
            self.add_overlay(root, index, overlay)?;
        }

        for bind in &layout.binds {
            let target = directory(root, &bind.target)?;
            mount_bind(bind.source.as_str(), fd_path(&target))?;
            self.targets.push(visible(&bind.target));
        }

        for output in &layout.outputs {
            make_output(root, output)?;
        }
        Ok(())
    }

    fn add_volume(&mut self, root: &OwnedFd, binding: &Mount) -> Result<()> {
        let target = directory(root, &binding.target)?;
        let mut flags = MOUNT_FLAGS;
        if binding.read_only {
            flags |= MountFlags::RDONLY;
        }

        let source = match &binding.encryption {
            Some(encryption) => open_encrypted(binding, encryption, &mut self.mappings)?,
            None => PathBuf::from(drive(binding.device)?),
        };
        mount(&source, fd_path(&target), "ext4", flags, Some(ON_DAMAGE))?;
        let visible = visible(&binding.target);
        self.targets.push(visible.clone());
        let mounted = fs::File::from(open(
            &visible,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
        )?);
        // The host may have made the drive larger. The volume works without the
        // rest of it.
        if !binding.read_only {
            let grown = fs::File::open(&source)
                .and_then(|device| files::block_device_bytes(&device))
                .and_then(|bytes| files::grow_ext4(&mounted, bytes));
            if let Err(error) = grown {
                eprintln!(
                    "the volume at {} did not grow: {}",
                    binding.target,
                    error.report()
                );
            }
        }

        self.roots.push(mounted);
        Ok(())
    }

    fn add_dataset(&mut self, root: &OwnedFd, dataset: &Dataset) -> Result<()> {
        let target = directory(root, &dataset.target)?;
        mount_version(dataset.device, &fd_path(&target))?;
        self.targets.push(visible(&dataset.target));
        Ok(())
    }

    fn add_overlay(&mut self, root: &OwnedFd, index: usize, overlay: &Overlay) -> Result<()> {
        let lower = match &overlay.lower {
            Lower::Drive(device) => {
                let lower = Path::new(LOWER_ROOT).join(device.to_string());
                fs::create_dir_all(&lower)?;
                mount_version(*device, &lower)?;
                self.targets.push(lower.clone());
                lower
            }
            Lower::Bound(path) => PathBuf::from(path),
        };
        let layers = platform::data_root().join(OVERLAYS).join(index.to_string());
        let (upper, work) = (layers.join("upper"), layers.join("work"));
        fs::create_dir_all(&upper)?;
        fs::create_dir_all(&work)?;
        let mut options = format!(
            "lowerdir={},upperdir={},workdir={}",
            lower.display(),
            upper.display(),
            work.display()
        );
        // gVisor keeps an overlay's own attributes on a gofer upper layer
        // only in user extended attributes.
        if platform::current() == Platform::Gvisor {
            options.push_str(",userxattr");
        }

        let options = CString::new(options).map_err(|error| {
            Error::invalid("an overlay's directories hold a NUL byte").with_source(error)
        })?;
        let target = directory(root, &overlay.target)?;
        mount(
            "overlay",
            fd_path(&target),
            "overlay",
            MOUNT_FLAGS,
            options.as_c_str(),
        )?;
        self.targets.push(visible(&overlay.target));
        Ok(())
    }

    fn undo(self) {
        drop(self.roots);
        for target in self.targets.into_iter().rev() {
            let _ = unmount(&target, UnmountFlags::empty());
        }

        for name in self.mappings {
            let _ = crypt::unmap(&name);
        }
    }
}

// The disk of a dataset version, which the host wrote as EROFS.
fn mount_version(device: u8, target: &Path) -> Result<()> {
    let flags = MOUNT_FLAGS | MountFlags::RDONLY;
    Ok(mount(
        drive(device)?.as_str(),
        target,
        "erofs",
        flags,
        None,
    )?)
}

// Maps the volume's drive through dm-crypt and returns the device that holds
// its plaintext, formatted the first time the drive is blank. The start of one
// whose VM ended while it formatted holds the encryption of zeros.
fn open_encrypted(
    binding: &Mount,
    encryption: &Encryption,
    mappings: &mut Vec<String>,
) -> Result<PathBuf> {
    let drive = PathBuf::from(drive(binding.device)?);
    let untouched = blank(&drive)?;
    let name = mapping_name(binding.device);
    let mapping = crypt::map(&drive, &name, &encryption.key, binding.read_only)?;
    mappings.push(mapping.name);
    if untouched || blank(&mapping.device)? {
        if binding.read_only {
            return Err(Error::invalid(
                "a volume mounted read-only was never written",
            ));
        }

        let status = Command::new(MKE2FS)
            .args(["-t", "ext4"])
            .args(encryption.format.arguments())
            .arg(&mapping.device)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .status()?;
        if !status.success() {
            return Err(Error::internal(format!(
                "formatting the volume on drive {} failed with {status}",
                binding.device
            )));
        }
    }
    Ok(mapping.device)
}

fn mapping_name(device: u8) -> String {
    format!("capsid-volume-{device}")
}

fn blank(drive: &Path) -> Result<bool> {
    let mut start = vec![0; BLANK_BYTES];
    fs::File::open(drive)?.read_exact(&mut start)?;
    Ok(start.iter().all(|byte| *byte == 0))
}

fn drive(device: u8) -> Result<String> {
    let path = format!("/dev/vd{}", char::from(b'd' + device));
    if !fs::symlink_metadata(&path)?.file_type().is_block_device() {
        return Err(Error::invalid("attached volume is not a block device"));
    }
    Ok(path)
}

fn visible(target: &str) -> PathBuf {
    platform::application_root().join(target.trim_start_matches('/'))
}

fn application_root() -> io::Result<OwnedFd> {
    open(
        platform::application_root(),
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::empty(),
    )
}

// Shows the application a directory of the agent at `target`.
pub(crate) fn bind(source: &Path, target: &str) -> Result<()> {
    let target = directory(&application_root()?, target)?;
    Ok(mount_bind(source, fd_path(&target))?)
}

// The directory at `target` below the application root, made if missing, with
// no link followed on the way.
fn directory(root: &OwnedFd, target: &str) -> Result<OwnedFd> {
    let mut directory = root.try_clone()?;
    for component in target.trim_start_matches('/').split('/') {
        files::ensure_directory_at(&directory, component, 0o755)?;
        directory = files::directory_at(&directory, component)?;
    }
    Ok(directory)
}

// An empty directory that any user of the application may write into, whose
// files become a new version of a dataset when the application succeeds.
fn make_output(root: &OwnedFd, target: &str) -> Result<()> {
    fchmod(directory(root, target)?, Mode::from_raw_mode(OUTPUT_MODE))?;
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
            .layout
            .volumes
            .iter()
            .position(|binding| binding.device == device)
            .ok_or_else(|| Error::not_found("no volume is mounted from that device"))?;
        if self.layout.volumes[index].read_only {
            return Err(Error::invalid("the volume is mounted read-only"));
        }
        self.roots
            .get(index)
            .ok_or_else(|| Error::conflict("the volume is no longer mounted"))
    }

    pub(crate) fn used(&self) -> Result<Vec<Used>> {
        self.layout
            .volumes
            .iter()
            .zip(&self.roots)
            .map(|(binding, root)| {
                Ok(Used {
                    device: binding.device,
                    filesystem: FilesystemUse::of(root)?,
                })
            })
            .collect()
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
        let timer = thread::Builder::new()
            .name("volume-thaw".into())
            .spawn(move || {
                thread::sleep(thaw_after);
                let mut frozen = lock(&shared);
                if frozen.get(&device) == Some(&freeze) {
                    let _ = set_frozen(&root, false);
                    frozen.remove(&device);
                }
            });
        if let Err(error) = timer {
            self.thaw(device)?;
            return Err(error.into());
        }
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

        self.fillers.clear();
        while let Some(root) = self.roots.pop() {
            let target = fs::read_link(fd_path(&root))?;
            drop(root);
            let unmounted = poll_until(UNMOUNT_TIMEOUT, UNMOUNT_INTERVAL, || {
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

        while let Some(name) = self.mappings.pop() {
            crypt::unmap(&name)?;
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
