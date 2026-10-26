//! Resource promises shared by application, builder, and management admission.

use std::{
    fs::File,
    io,
    ops::{Add, AddAssign},
    os::unix::fs::MetadataExt,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

const HEADROOM_MIB: u64 = 512;

/// Memory budgets and disk space that active work can still consume.
/// Allocated files already reduce filesystem free space; individual owners may
/// conservatively retain their complete disk budget until termination.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Reservations {
    pub memory_mib: u64,
    pub disk_bytes: u64,
}

impl Reservations {
    pub fn fits_memory(self, available_mib: u64, needed_mib: u64) -> bool {
        self.memory_mib
            .checked_add(needed_mib)
            .and_then(|total| total.checked_add(HEADROOM_MIB))
            .is_some_and(|total| total <= available_mib)
    }

    pub fn fits_disk(self, available_bytes: u64, needed_bytes: u64) -> bool {
        self.disk_bytes
            .checked_add(needed_bytes)
            .and_then(|total| total.checked_add(HEADROOM_MIB * 1024 * 1024))
            .is_some_and(|total| total <= available_bytes)
    }
}

impl Add for Reservations {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            memory_mib: self.memory_mib.saturating_add(other.memory_mib),
            disk_bytes: self.disk_bytes.saturating_add(other.disk_bytes),
        }
    }
}

impl AddAssign for Reservations {
    fn add_assign(&mut self, other: Self) {
        *self = *self + other;
    }
}

pub(crate) fn host_memory() -> io::Result<(u64, u64)> {
    let memory = std::fs::read_to_string("/proc/meminfo")?;
    let field = |name: &str| -> io::Result<u64> {
        memory
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .and_then(|value| value.split_whitespace().next())
            .ok_or_else(|| io::Error::other("missing host memory information"))?
            .parse::<u64>()
            .map(|kb| kb / 1024)
            .map_err(io::Error::other)
    };
    Ok((field("MemTotal:")?, field("MemAvailable:")?))
}

/// Only the control actor creates promises. Blocking allocation tasks can
/// release them after fallocate, or abandon them before any further writes.
#[derive(Default)]
pub(crate) struct UploadBudget {
    pending: Arc<AtomicU64>,
}

impl UploadBudget {
    pub(crate) fn reservations(&self) -> Reservations {
        Reservations {
            memory_mib: 0,
            disk_bytes: self.pending.load(Ordering::Acquire),
        }
    }

    pub(crate) fn claim(&mut self, bytes: u64, reserved: u64) -> io::Result<UploadAllocation> {
        let mut current = self.pending.load(Ordering::Acquire);
        loop {
            let updated = current
                .checked_add(reserved)
                .ok_or_else(|| io::Error::other("upload reservation overflow"))?;
            match self.pending.compare_exchange_weak(
                current,
                updated,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => current = actual,
            }
        }
        Ok(UploadAllocation {
            pending: Arc::clone(&self.pending),
            bytes,
            reserved,
        })
    }
}

/// A staging promise follows its blocking allocation task even if its async
/// caller disconnects. Once consumed, the full file is charged to statvfs.
pub(crate) struct UploadAllocation {
    pending: Arc<AtomicU64>,
    bytes: u64,
    reserved: u64,
}

impl UploadAllocation {
    pub(crate) fn preallocate(self, file: &File) -> io::Result<()> {
        rustix::fs::fallocate(file, rustix::fs::FallocateFlags::empty(), 0, self.bytes)?;
        file.sync_all()?;
        let metadata = file.metadata()?;
        if metadata.len() != self.bytes || metadata.blocks().saturating_mul(512) < self.bytes {
            return Err(io::Error::other(
                "artifact staging did not retain its full physical allocation",
            ));
        }
        // Dropping self releases only a future promise. The allocated blocks
        // already reduce free space before an admission reader can observe zero.
        Ok(())
    }
}

impl Drop for UploadAllocation {
    fn drop(&mut self) {
        self.pending.fetch_sub(self.reserved, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staging_promise_becomes_a_fully_allocated_file_before_it_is_released() -> io::Result<()> {
        let mut budget = UploadBudget::default();
        let claim = budget.claim(4097, 8192)?;
        assert_eq!(budget.reservations().disk_bytes, 8192);
        let file = tempfile::tempfile()?;
        claim.preallocate(&file)?;
        assert_eq!(budget.reservations().disk_bytes, 0);
        assert_eq!(file.metadata()?.len(), 4097);
        assert!(file.metadata()?.blocks() * 512 >= 4097);
        Ok(())
    }

    #[test]
    fn failed_allocation_abandons_only_its_own_future_promise() -> io::Result<()> {
        let mut budget = UploadBudget::default();
        let retained = budget.claim(4096, 4096)?;
        let failed = budget.claim(8192, 8192)?;
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("read-only");
        std::fs::write(&path, b"")?;
        let file = File::open(path)?;
        assert!(failed.preallocate(&file).is_err());
        assert_eq!(budget.reservations().disk_bytes, 4096);
        drop(retained);
        assert_eq!(budget.reservations().disk_bytes, 0);
        Ok(())
    }

    #[test]
    fn application_and_builder_promises_share_the_inclusive_headroom_boundary() {
        let applications = Reservations {
            memory_mib: 256,
            disk_bytes: 64 * 1024 * 1024,
        };
        let builders = Reservations {
            memory_mib: 384,
            disk_bytes: 2048 * 1024 * 1024,
        };
        let reserved = applications + builders;
        assert!(!reserved.fits_memory(1407, 256));
        assert!(reserved.fits_memory(1408, 256));
        let disk = (64 + 2048 + 128 + HEADROOM_MIB) * 1024 * 1024;
        assert!(!reserved.fits_disk(disk - 1, 128 * 1024 * 1024));
        assert!(reserved.fits_disk(disk, 128 * 1024 * 1024));
    }

    #[test]
    fn overflow_cannot_make_an_unrepresentable_reservation_fit() {
        let reserved = Reservations {
            memory_mib: u64::MAX,
            disk_bytes: u64::MAX,
        } + Reservations {
            memory_mib: 1,
            disk_bytes: 1,
        };
        assert!(!reserved.fits_memory(u64::MAX, 0));
        assert!(!reserved.fits_disk(u64::MAX, 0));
    }
}
