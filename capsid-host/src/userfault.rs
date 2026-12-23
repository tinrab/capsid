use std::{
    fs,
    os::{fd::OwnedFd, unix::fs::FileTypeExt},
};

use capsid_core::len_u64;
use rustix::{
    fs::{Mode, OFlags, open},
    io::{self, Errno, read},
    ioctl::{Opcode, Updater, ioctl, opcode},
    process,
};

use crate::{
    conversion::to_usize,
    error::{Error, Result},
};

const DEVICE: &str = "/dev/userfaultfd";

const UNPRIVILEGED: &str = "/proc/sys/vm/unprivileged_userfaultfd";

const GROUP: u8 = 0xAA;

#[repr(C)]
struct Range {
    start: u64,

    len: u64,
}

#[repr(C)]
struct Copy {
    dst: u64,

    src: u64,

    len: u64,

    mode: u64,

    copy: i64,
}

#[repr(C)]
struct ZeroPage {
    range: Range,

    mode: u64,

    zeropage: i64,
}

const UNREGISTER: Opcode = opcode::read::<Range>(GROUP, 0x01);

const WAKE: Opcode = opcode::read::<Range>(GROUP, 0x02);

const COPY: Opcode = opcode::read_write::<Copy>(GROUP, 0x03);

const ZEROPAGE: Opcode = opcode::read_write::<ZeroPage>(GROUP, 0x04);

// `struct uffd_msg`: the event, then for a fault its flags and address.
const MESSAGE_BYTES: usize = 32;

const EVENT_PAGEFAULT: u8 = 0x12;

const EVENT_REMOVE: u8 = 0x15;

// Whether a VMM can create a userfaultfd for kernel and user faults alike,
// as Firecracker does: a jailed one through the device the jailer makes, a
// confined one through the device, the sysctl, or as root.
pub fn available(jailed: bool) -> bool {
    let device = fs::metadata(DEVICE).is_ok_and(|metadata| metadata.file_type().is_char_device());
    if jailed {
        return device;
    }

    (device && open(DEVICE, OFlags::RDWR | OFlags::CLOEXEC, Mode::empty()).is_ok())
        || fs::read_to_string(UNPRIVILEGED).is_ok_and(|value| value.trim() == "1")
        || process::geteuid().is_root()
}

pub enum Event {
    Fault(u64),
    // The VMM gave memory back, as a balloon does.
    Remove,
}

// How a copy or a zero fill ended. While the VMM changes its memory, as a
// balloon that gives pages back does, the kernel refuses to fill it until
// the event that says so is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Filled {
    Done,
    Changing,
}

// A userfaultfd that another process, the VMM, created and registered its
// guest memory with, as a page server holds it. Its calls only fill and
// release memory the VMM registered.
pub struct Userfault(OwnedFd);

impl Userfault {
    pub fn new(fd: OwnedFd) -> Self {
        Self(fd)
    }

    // The next event, or `None` when none waits; the VMM made the fd
    // non-blocking.
    pub fn next_event(&self) -> Result<Option<Event>> {
        let mut message = [0; MESSAGE_BYTES];
        match read(&self.0, &mut message) {
            Ok(MESSAGE_BYTES) => {}
            Ok(_) => return Err(Error::invalid("short userfaultfd message")),
            Err(Errno::AGAIN) => return Ok(None),
            Err(error) => return Err(error.into()),
        }

        match message[0] {
            EVENT_PAGEFAULT => {
                let mut address = [0; 8];
                address.copy_from_slice(&message[16..24]);
                Ok(Some(Event::Fault(u64::from_ne_bytes(address))))
            }
            EVENT_REMOVE => Ok(Some(Event::Remove)),
            _ => Err(Error::invalid("unexpected userfaultfd event")),
        }
    }

    // Copies `bytes` to `address` and wakes the threads that wait there.
    // Pages already there are kept, a page of `page` bytes at a time.
    pub fn copy(&self, address: u64, bytes: &[u8], page: u64) -> Result<Filled> {
        match self.copy_range(address, bytes) {
            Err(Errno::EXIST) => {
                for (index, chunk) in bytes.chunks(to_usize(page, "page size")?).enumerate() {
                    let at = address + len_u64(index) * page;
                    match self.copy_range(at, chunk) {
                        Ok(()) | Err(Errno::EXIST) => {}
                        Err(Errno::AGAIN) => return Ok(Filled::Changing),
                        Err(error) => return Err(error.into()),
                    }
                }
                Ok(Filled::Done)
            }
            Err(Errno::AGAIN) => Ok(Filled::Changing),
            result => Ok(result.map(|()| Filled::Done)?),
        }
    }

    // Maps zeros at `address` and wakes the threads that wait there.
    pub fn zero(&self, address: u64, length: u64, page: u64) -> Result<Filled> {
        match self.zero_range(address, length) {
            Err(Errno::EXIST) => {
                for at in (address..address + length).step_by(to_usize(page, "page size")?) {
                    match self.zero_range(at, page) {
                        Ok(()) | Err(Errno::EXIST) => {}
                        Err(Errno::AGAIN) => return Ok(Filled::Changing),
                        Err(error) => return Err(error.into()),
                    }
                }
                Ok(Filled::Done)
            }
            Err(Errno::AGAIN) => Ok(Filled::Changing),
            result => Ok(result.map(|()| Filled::Done)?),
        }
    }

    pub fn wake(&self, address: u64, length: u64) -> Result<()> {
        let mut range = Range {
            start: address,
            len: length,
        };
        Ok(self.range_ioctl::<WAKE>(&mut range)?)
    }

    pub fn unregister(&self, address: u64, length: u64) -> Result<()> {
        let mut range = Range {
            start: address,
            len: length,
        };
        Ok(self.range_ioctl::<UNREGISTER>(&mut range)?)
    }

    #[allow(unsafe_code)]
    fn copy_range(&self, address: u64, bytes: &[u8]) -> io::Result<()> {
        let mut done = 0;
        while done < bytes.len() {
            let rest = &bytes[done..];
            let mut copy = Copy {
                dst: address + len_u64(done),
                src: len_u64(rest.as_ptr().addr()),
                len: len_u64(rest.len()),
                mode: 0,
                copy: 0,
            };
            // SAFETY: the kernel reads `len` bytes at `src`, which `rest`
            // holds, and writes them only into memory registered with this
            // userfaultfd, which belongs to the VMM that created it.
            let result = unsafe { ioctl(&self.0, Updater::<COPY, _>::new(&mut copy)) };
            match result {
                Ok(()) => return Ok(()),
                // The VMM's memory changed under the copy; what was copied
                // stays, and the rest is copied again. Nothing copied means
                // the change waits for its event to be read.
                Err(Errno::AGAIN) => match usize::try_from(copy.copy) {
                    Ok(copied) if copied > 0 => done += copied,
                    _ => return Err(Errno::AGAIN),
                },
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    #[allow(unsafe_code)]
    fn zero_range(&self, mut address: u64, mut length: u64) -> io::Result<()> {
        loop {
            let mut zero = ZeroPage {
                range: Range {
                    start: address,
                    len: length,
                },
                mode: 0,
                zeropage: 0,
            };
            // SAFETY: the kernel maps zeros only into memory registered with
            // this userfaultfd, which belongs to the VMM that created it, and
            // writes its result into `zero`.
            match unsafe { ioctl(&self.0, Updater::<ZEROPAGE, _>::new(&mut zero)) } {
                // As for a copy, what was mapped stays.
                Err(Errno::AGAIN) => match u64::try_from(zero.zeropage) {
                    Ok(done) if done > 0 => {
                        address += done;
                        length -= done;
                    }
                    _ => return Err(Errno::AGAIN),
                },
                result => return result,
            }
        }
    }

    #[allow(unsafe_code)]
    fn range_ioctl<const OPCODE: Opcode>(&self, range: &mut Range) -> io::Result<()> {
        // SAFETY: the kernel reads the range from `range`, and changes only
        // how the VMM's registered memory faults.
        unsafe { ioctl(&self.0, Updater::<OPCODE, _>::new(range)) }
    }
}
