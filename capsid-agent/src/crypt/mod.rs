use std::{
    fmt::Write as _,
    fs,
    path::{Path, PathBuf},
};

use capsid_guest::{Error, Result};
use rustix::{
    fs::{Mode, OFlags, open},
    io,
    ioctl::{Opcode, Updater, ioctl, opcode},
};
use zeroize::Zeroizing;

// The device-mapper control device that devtmpfs makes when the kernel has
// device mapper.
const CONTROL: &str = "/dev/mapper/control";

// The interface version this module speaks, as `DM_VERSION_*` in
// `linux/dm-ioctl.h`; the kernel takes any minor version up to its own.
const VERSION: [u32; 3] = [4, 0, 0];

// `struct dm_ioctl`, which every request starts with, and the offsets of its
// fields.
const HEADER_SIZE: u32 = 312;

const HEADER_BYTES: usize = HEADER_SIZE as usize;

const DATA_SIZE: usize = 12;

const DATA_START: usize = 16;

const TARGET_COUNT: usize = 20;

const FLAGS: usize = 28;

const DEV: usize = 40;

const NAME: usize = 48;

const NAME_BYTES: usize = 128;

// `struct dm_target_spec`, which follows the header in a table load, then
// its parameters.
const TARGET_BYTES: usize = 40;

const TARGET_LENGTH: usize = 8;

const TARGET_TYPE: usize = 24;

const TARGET_TYPE_BYTES: usize = 16;

const CRYPT: &[u8] = b"crypt";

// A request with one target and its parameters, which hold a 128-digit key
// and a device path.
const REQUEST_SIZE: u32 = 1024;

const REQUEST_BYTES: usize = REQUEST_SIZE as usize;

// Opens the drive under a table read-only, as Firecracker attaches the drive
// of a read-only mount.
const READ_ONLY: u32 = 1;

// Asks the kernel to wipe the buffers that held the request, which carries
// the key.
const SECURE_DATA: u32 = 1 << 15;

const SECTOR_BYTES: u64 = 512;

const DM_IOCTL: u8 = 0xfd;

#[repr(C)]
struct Header([u8; HEADER_BYTES]);

const DEV_CREATE: Opcode = opcode::read_write::<Header>(DM_IOCTL, 3);

const DEV_REMOVE: Opcode = opcode::read_write::<Header>(DM_IOCTL, 4);

const DEV_SUSPEND: Opcode = opcode::read_write::<Header>(DM_IOCTL, 6);

const TABLE_LOAD: Opcode = opcode::read_write::<Header>(DM_IOCTL, 9);

#[repr(C, align(8))]
struct Request(Zeroizing<[u8; REQUEST_BYTES]>);

impl Request {
    fn create(name: &str) -> Result<Self> {
        if name.is_empty() || name.len() >= NAME_BYTES {
            return Err(Error::invalid("a device-mapper name has 1 to 127 bytes"));
        }

        let mut request = Self(Zeroizing::new([0; REQUEST_BYTES]));
        for (index, part) in VERSION.iter().enumerate() {
            request.put_u32(index * 4, *part);
        }

        request.put_u32(DATA_SIZE, REQUEST_SIZE);
        request.put_u32(DATA_START, HEADER_SIZE);
        request.0[NAME..NAME + name.len()].copy_from_slice(name.as_bytes());
        Ok(request)
    }

    fn put_u32(&mut self, offset: usize, value: u32) {
        self.0[offset..offset + 4].copy_from_slice(&value.to_ne_bytes());
    }

    fn put_u64(&mut self, offset: usize, value: u64) {
        self.0[offset..offset + 8].copy_from_slice(&value.to_ne_bytes());
    }

    fn u64_at(&self, offset: usize) -> u64 {
        let mut bytes = [0; 8];
        bytes.copy_from_slice(&self.0[offset..offset + 8]);
        u64::from_ne_bytes(bytes)
    }
}

#[expect(
    unsafe_code,
    reason = "device-mapper ioctls have no safe wrapper in rustix or nix"
)]
fn send<const OPCODE: Opcode>(control: &fs::File, request: &mut Request) -> io::Result<()> {
    // SAFETY: each opcode takes a `struct dm_ioctl` followed by the data that
    // its `data_size` counts; the request is that long, aligned for the
    // struct's u64 field, and outlives the call.
    unsafe { ioctl(control, Updater::<OPCODE, Request>::new(request)) }
}

// A drive opened through dm-crypt: the mapped device that holds the
// plaintext, and the name that removes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Mapping {
    pub name: String,

    pub device: PathBuf,
}

// The parameters of a crypt target, as dm-crypt's documentation lists them:
// the cipher, the key in hex, the IV offset, the device, and the start.
fn parameters(key: &[u8], drive: &Path) -> Result<Zeroizing<String>> {
    let drive = drive
        .to_str()
        .ok_or_else(|| Error::invalid("a drive's path is not UTF-8"))?;
    let mut text = Zeroizing::new(String::from("aes-xts-plain64 "));
    for byte in key {
        // Writing to a String can't fail.
        let _ = write!(text, "{byte:02x}");
    }

    let _ = write!(text, " 0 {drive} 0");
    Ok(text)
}

// Maps `drive` through dm-crypt under `name` with AES-XTS and `key`, 64
// bytes, and returns the device that holds its plaintext.
pub(crate) fn map(drive: &Path, name: &str, key: &[u8], read_only: bool) -> Result<Mapping> {
    let control = control()?;
    let sectors = sectors(drive)?;
    send::<DEV_CREATE>(&control, &mut Request::create(name)?)?;
    let loaded = (|| {
        let mut table = Request::create(name)?;
        table.put_u32(TARGET_COUNT, 1);
        let access = if read_only { READ_ONLY } else { 0 };
        table.put_u32(FLAGS, SECURE_DATA | access);
        let target = HEADER_BYTES;
        table.put_u64(target + TARGET_LENGTH, sectors);
        table.0[target + TARGET_TYPE..target + TARGET_TYPE + TARGET_TYPE_BYTES][..CRYPT.len()]
            .copy_from_slice(CRYPT);
        let parameters = parameters(key, drive)?;
        let start = target + TARGET_BYTES;
        if start + parameters.len() >= REQUEST_BYTES {
            return Err(Error::invalid("a crypt table's parameters are too long"));
        }

        table.0[start..start + parameters.len()].copy_from_slice(parameters.as_bytes());
        send::<TABLE_LOAD>(&control, &mut table)?;
        // Resuming a device that has a table waiting makes the table live.
        let mut resume = Request::create(name)?;
        send::<DEV_SUSPEND>(&control, &mut resume)?;
        Ok(resume.u64_at(DEV))
    })();
    let dev = match loaded {
        Ok(dev) => dev,
        Err(error) => {
            let _ = send::<DEV_REMOVE>(&control, &mut Request::create(name)?);
            return Err(error);
        }
    };
    Ok(Mapping {
        name: name.to_owned(),
        device: PathBuf::from(format!("/dev/dm-{}", minor(dev))),
    })
}

// Removes a mapping whose file system is unmounted.
pub(crate) fn unmap(name: &str) -> Result<()> {
    let control = control()?;
    send::<DEV_REMOVE>(&control, &mut Request::create(name)?)?;
    Ok(())
}

fn control() -> Result<fs::File> {
    Ok(fs::File::from(open(
        CONTROL,
        OFlags::RDWR | OFlags::CLOEXEC,
        Mode::empty(),
    )?))
}

// The minor number of a device number as the kernel encodes it for
// userspace (`new_encode_dev`).
fn minor(dev: u64) -> u64 {
    (dev & 0xff) | ((dev >> 12) & 0xfff00)
}

// The size of a block device in 512-byte sectors, from sysfs.
fn sectors(drive: &Path) -> Result<u64> {
    let name = drive
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| Error::invalid("a drive's path names no device"))?;
    let text = fs::read_to_string(format!("/sys/class/block/{name}/size"))?;
    let sectors = text
        .trim()
        .parse::<u64>()
        .map_err(|error| Error::internal("a drive's size is not a number").with_source(error))?;
    if sectors == 0 || sectors.checked_mul(SECTOR_BYTES).is_none() {
        return Err(Error::invalid("a drive has no usable size"));
    }
    Ok(sectors)
}

#[cfg(test)]
mod tests;
