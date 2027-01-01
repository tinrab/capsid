use std::{
    fmt::Write as _,
    fs,
    path::{Path, PathBuf},
};

use capsid_core::files;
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

// Fails every read and write.
const ERROR: &[u8] = b"error";

// A request with one target and its parameters, which hold a 128-digit key
// and a device path.
const REQUEST_SIZE: u32 = 1024;

const REQUEST_BYTES: usize = REQUEST_SIZE as usize;

// Opens the drive under a table read-only, as Firecracker attaches the drive
// of a read-only mount.
const READ_ONLY: u32 = 1;

// Suspends the device without writing back what its filesystem has in memory.
const SKIP_LOCKFS: u32 = 1 << 10;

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

const DEV_STATUS: Opcode = opcode::read_write::<Header>(DM_IOCTL, 7);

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
    pub(crate) name: String,

    pub(crate) device: PathBuf,
}

// What a mapped device does with its requests: one target for all of it.
struct Table<'a> {
    target: &'a [u8],

    sectors: u64,

    parameters: &'a str,

    flags: u32,
}

impl Table<'_> {
    // Has the table wait until `resume` makes it live.
    fn load(&self, control: &fs::File, name: &str) -> Result<()> {
        let mut request = Request::create(name)?;
        request.put_u32(TARGET_COUNT, 1);
        request.put_u32(FLAGS, self.flags);
        let target = HEADER_BYTES;
        request.put_u64(target + TARGET_LENGTH, self.sectors);
        request.0[target + TARGET_TYPE..target + TARGET_TYPE + TARGET_TYPE_BYTES]
            [..self.target.len()]
            .copy_from_slice(self.target);
        let parameters = self.parameters.as_bytes();
        let start = target + TARGET_BYTES;
        if start + parameters.len() >= REQUEST_BYTES {
            return Err(Error::invalid("a table's parameters are too long"));
        }

        request.0[start..start + parameters.len()].copy_from_slice(parameters);
        send::<TABLE_LOAD>(control, &mut request)?;
        Ok(())
    }
}

// Makes the table that waits for the device live, and answers the device's
// number.
fn resume(control: &fs::File, name: &str, flags: u32) -> Result<u64> {
    let mut request = Request::create(name)?;
    request.put_u32(FLAGS, flags);
    send::<DEV_SUSPEND>(control, &mut request)?;
    Ok(request.u64_at(DEV))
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
    let sectors = files::block_device_bytes(&fs::File::open(drive)?)? / SECTOR_BYTES;
    if sectors == 0 {
        return Err(Error::invalid("a drive has no usable size"));
    }

    send::<DEV_CREATE>(&control, &mut Request::create(name)?)?;
    let access = if read_only { READ_ONLY } else { 0 };
    let loaded = parameters(key, drive).and_then(|parameters| {
        let table = Table {
            target: CRYPT,
            sectors,
            parameters: &parameters,
            flags: SECURE_DATA | access,
        };
        table.load(&control, name)?;
        resume(&control, name, 0)
    });
    let dev = match loaded {
        Ok(dev) => dev,
        Err(error) => {
            let _ = send::<DEV_REMOVE>(&control, &mut Request::create(name)?);
            return Err(error);
        }
    };
    Ok(Mapping {
        name: name.to_owned(),
        device: device(dev),
    })
}

// Has the device under `name` fail every request from here on, also those for
// what its filesystem has not written yet.
pub(crate) fn fail(name: &str) -> Result<()> {
    let control = control()?;
    let mut status = Request::create(name)?;
    send::<DEV_STATUS>(&control, &mut status)?;
    let device = device(status.u64_at(DEV));
    let table = Table {
        target: ERROR,
        sectors: files::block_device_bytes(&fs::File::open(device)?)? / SECTOR_BYTES,
        parameters: "",
        flags: 0,
    };
    table.load(&control, name)?;
    resume(&control, name, SKIP_LOCKFS)?;
    Ok(())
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

// The device with a number as the kernel encodes it for userspace
// (`new_encode_dev`).
fn device(number: u64) -> PathBuf {
    let minor = (number & 0xff) | ((number >> 12) & 0xfff00);
    PathBuf::from(format!("/dev/dm-{minor}"))
}
