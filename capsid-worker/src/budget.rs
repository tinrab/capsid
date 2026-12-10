use std::{
    fs::File,
    mem,
    num::NonZeroU64,
    os::unix::fs::MetadataExt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use capsid_core::{Category, procfs, sync};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_membership::p2p;
use capsid_model::PendingReason;
use capsid_p2p::MemoryReservation;
use capsid_placement::reservation::Reservations;
use rustix::fs::{self, FallocateFlags, statvfs};

// Who a reservation belongs to: the worker, for its instances, volumes, and
// file management, or the controller beside it, for image builds, registry
// pulls, and publishers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Share {
    Worker,

    Controller,
}

// `None` while an owner's reservations cannot be read, which holds the other
// one's admissions back too.
struct Shares {
    worker: Option<Reservations>,
    controller: Option<Reservations>,
    peer_network: Option<MemoryReservation>,
}

impl Shares {
    fn share(&mut self, share: Share) -> &mut Option<Reservations> {
        match share {
            Share::Worker => &mut self.worker,
            Share::Controller => &mut self.controller,
        }
    }

    fn beside(&self, share: Share) -> Option<Reservations> {
        let other = match share {
            Share::Worker => self.controller,
            Share::Controller => self.worker,
        }?;
        Some(
            other
                + Reservations {
                    memory_mib: self
                        .peer_network
                        .map_or(0, |reservation| reservation.memory_mib),
                    disk_bytes: 0,
                },
        )
    }
}

// The memory and disk of this host that is promised and not used yet. A
// daemon's worker and its controller admit against one budget.
#[derive(Clone)]
pub struct HostBudget {
    root: StateRoot,
    shares: Arc<Mutex<Shares>>,
    uploads: UploadBudget,
}

impl HostBudget {
    pub fn open(root: &StateRoot) -> Result<Self> {
        let budget = Self {
            root: root.to_owned(),
            shares: Arc::new(Mutex::new(Shares {
                worker: Some(Reservations::default()),
                controller: Some(Reservations::default()),
                peer_network: None,
            })),
            uploads: UploadBudget::default(),
        };
        budget.reserve_peer_network(p2p::peer_memory_reservation(root)?)?;
        Ok(budget)
    }

    pub fn peer_network(&self) -> Option<MemoryReservation> {
        sync::lock(&self.shares).peer_network
    }

    pub fn set(&self, share: Share, reservations: Option<Reservations>) {
        *sync::lock(&self.shares).share(share) = reservations;
    }

    // What everything on this host but `share` holds.
    pub fn beside(&self, share: Share) -> Option<Reservations> {
        Some(sync::lock(&self.shares).beside(share)? + self.uploads.reservations())
    }

    // Adds `needed` to what `share` holds now, if the host has room for both.
    // The lock keeps the two owners from taking the same room.
    pub fn admit(&self, share: Share, held: Reservations, needed: Reservations) -> Result<()> {
        let mut shares = sync::lock(&self.shares);
        let total = shares
            .beside(share)
            .ok_or_else(|| Error::from(PendingReason::ReservationsUnavailable))?
            + self.uploads.reservations()
            + held;
        let memory = procfs::meminfo()?;
        if !total.fits_memory(memory.total_mib, needed.memory_mib)
            || !Reservations::default().fits_memory(memory.available_mib, needed.memory_mib)
        {
            return Err(Error::from(PendingReason::MemoryCapacity));
        }

        let disk = statvfs(&*self.root)?;
        let available = disk.f_bavail.saturating_mul(disk.f_frsize);
        if !total.fits_disk(available, needed.disk_bytes) {
            return Err(Error::from(PendingReason::DiskCapacity));
        }

        *shares.share(share) = Some(held + needed);
        Ok(())
    }

    // Returns the reservation this one replaces.
    pub fn reserve_peer_network(
        &self,
        reservation: Option<MemoryReservation>,
    ) -> Result<Option<MemoryReservation>> {
        let mut shares = sync::lock(&self.shares);
        if let Some(reservation) = reservation {
            let memory = procfs::meminfo()?;
            if !reservation.fits(memory.total_mib) {
                return Err(Error::invalid("invalid peer networking memory reservation"));
            }

            let extra = reservation
                .memory_mib
                .saturating_sub(shares.peer_network.map_or(0, |old| old.memory_mib));
            if !Reservations::default().fits_memory(memory.available_mib, extra) {
                return Err(Error::busy("insufficient host memory for peer networking"));
            }
        }
        Ok(mem::replace(&mut shares.peer_network, reservation))
    }

    pub fn reserve_upload(&self, bytes: u64) -> Result<UploadAllocation> {
        let shares = sync::lock(&self.shares);
        let held = shares
            .worker
            .zip(shares.controller)
            .map(|(worker, controller)| worker + controller + self.uploads.reservations())
            .ok_or_else(|| {
                Error::busy(
                    "shared resource reservations are unavailable; retry after node state can be inspected",
                )
            })?;
        let disk = statvfs(&*self.root)?;
        let block = NonZeroU64::new(disk.f_frsize)
            .ok_or_else(|| Error::internal("filesystem reported a zero allocation block size"))?
            .get();
        let reserved = bytes
            .div_ceil(block)
            .checked_mul(block)
            .ok_or_else(|| Error::internal("artifact reservation overflow"))?;
        if !held.fits_disk(disk.f_bavail.saturating_mul(block), reserved) {
            return Err(Error::failure(
                Category::StorageFull,
                "insufficient unreserved disk capacity for artifact staging and cleanup headroom",
            ));
        }
        self.uploads.claim(bytes, reserved)
    }
}

#[derive(Clone, Default)]
struct UploadBudget {
    pending: Arc<AtomicU64>,
}

impl UploadBudget {
    fn reservations(&self) -> Reservations {
        Reservations {
            memory_mib: 0,
            disk_bytes: self.pending.load(Ordering::Acquire),
        }
    }

    fn claim(&self, bytes: u64, reserved: u64) -> Result<UploadAllocation> {
        let mut current = self.pending.load(Ordering::Acquire);
        loop {
            let updated = current
                .checked_add(reserved)
                .ok_or_else(|| Error::internal("upload reservation overflow"))?;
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

pub struct UploadAllocation {
    pending: Arc<AtomicU64>,
    bytes: u64,
    reserved: u64,
}

impl UploadAllocation {
    pub fn preallocate(self, file: &File) -> Result<()> {
        fs::fallocate(file, FallocateFlags::empty(), 0, self.bytes)?;
        file.sync_all()?;
        let metadata = file.metadata()?;
        if metadata.len() != self.bytes || metadata.blocks().saturating_mul(512) < self.bytes {
            return Err(Error::internal(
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
    use std::fs;

    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_staging_promise_becomes_a_fully_allocated_file_before_it_is_released() -> Result {
        let budget = UploadBudget::default();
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
    fn test_failed_allocation_abandons_only_its_own_future_promise() -> Result {
        let budget = UploadBudget::default();
        let retained = budget.claim(4096, 4096)?;
        let failed = budget.claim(8192, 8192)?;
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("read-only");
        fs::write(&path, b"")?;
        let file = File::open(path)?;
        assert!(failed.preallocate(&file).is_err());
        assert_eq!(budget.reservations().disk_bytes, 4096);
        drop(retained);
        assert_eq!(budget.reservations().disk_bytes, 0);
        Ok(())
    }
}
