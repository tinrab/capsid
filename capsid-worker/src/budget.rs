use std::{
    collections::BTreeMap,
    fs::File,
    mem,
    num::NonZeroU8,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use capsid_checkpoint::ledger;
use capsid_core::{procfs, sync, units::MIB};
use capsid_disk as disk;
use capsid_error::{Error, Result};
use capsid_host::{DiskSpace, StateRoot};
use capsid_membership::p2p;
use capsid_model::{AttemptId, PendingReason, load::Shortage, placement::Resource};
use capsid_p2p::MemoryReservation;
use capsid_placement::reservation::{Reservations, Room};
use tokio::sync::watch;

use crate::grants::{self, Grant, GrantRoom};

// A worker tries again to start an attempt that found no room within this.
const REFUSED_TTL: Duration = Duration::from_secs(5);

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

    // What the instances that reserved less than their size have now.
    grants: BTreeMap<AttemptId, Grant>,

    // The attempts that found too little memory to start.
    refused: BTreeMap<AttemptId, Refused>,
}

struct Refused {
    needed_mib: u64,

    at: Instant,
}

impl Shares {
    fn granted_mib(&self) -> u64 {
        self.grants.values().map(Grant::beyond_mib).sum()
    }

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
                    ..Reservations::default()
                },
        )
    }
}

// How much of the host's memory Capsid may use, and how many times it may
// promise it.
#[derive(Debug, Clone, Copy)]
pub struct MemoryOptions {
    // All of it when not set.
    pub limit_bytes: Option<u64>,

    pub overcommit: NonZeroU8,
}

impl Default for MemoryOptions {
    fn default() -> Self {
        Self {
            limit_bytes: None,
            overcommit: NonZeroU8::MIN,
        }
    }
}

// The memory and disk of this host that is promised and not used yet. A
// daemon's worker and its controller admit against one budget.
#[derive(Clone)]
pub struct HostBudget {
    root: StateRoot,

    memory: MemoryOptions,

    shares: Arc<Mutex<Shares>>,

    uploads: UploadBudget,

    shortage: watch::Sender<Shortage>,
}

impl HostBudget {
    pub fn open(root: &StateRoot, memory: MemoryOptions) -> Result<Self> {
        let budget = Self {
            root: root.to_owned(),
            memory,
            shares: Arc::new(Mutex::new(Shares {
                worker: Some(Reservations::default()),
                controller: Some(Reservations::default()),
                peer_network: None,
                grants: BTreeMap::new(),
                refused: BTreeMap::new(),
            })),
            uploads: UploadBudget::default(),
            shortage: watch::Sender::default(),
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

    // What the host has for all that it promises.
    pub fn room(&self) -> Result<Room> {
        self.room_beside(&sync::lock(&self.shares))
    }

    fn room_beside(&self, shares: &Shares) -> Result<Room> {
        let host = procfs::meminfo()?;
        let memory_mib = self.memory.limit_bytes.map_or(host.total_mib, |limit| {
            host.total_mib.min(limit / MIB).max(1)
        });
        let mut room = Room {
            memory_mib,
            sizes_mib: memory_mib.saturating_mul(u64::from(self.memory.overcommit.get())),
            granted_mib: shares.granted_mib(),
            available_mib: host.available_mib.min(memory_mib),
            checkpoint_free_bytes: 0,
        };
        // Only instances that reserve less than their size need it.
        if room.overcommits() {
            room.checkpoint_free_bytes = ledger::room(&self.root)?.free;
        }
        Ok(room)
    }

    // Whether instances that reserve less than their size get the rest only
    // while there is some.
    pub(crate) fn overcommits(&self) -> bool {
        self.memory.overcommit > NonZeroU8::MIN
    }

    pub(crate) fn granted_mib(&self, attempt: AttemptId) -> Option<u64> {
        let shares = sync::lock(&self.shares);
        shares.grants.get(&attempt).map(|grant| grant.granted_mib)
    }

    pub fn grants(&self) -> BTreeMap<AttemptId, Grant> {
        sync::lock(&self.shares).grants.clone()
    }

    // Keeps the grants of `bursting` alone. `found` makes one for an attempt
    // that has none yet.
    pub(crate) fn track_grants(
        &self,
        bursting: &BTreeMap<AttemptId, Reservations>,
        found: impl Fn(AttemptId, Reservations) -> Result<Grant>,
    ) -> Result<()> {
        let mut shares = sync::lock(&self.shares);
        shares
            .grants
            .retain(|attempt, _| bursting.contains_key(attempt));
        for (attempt, memory) in bursting {
            if !shares.grants.contains_key(attempt) {
                shares.grants.insert(*attempt, found(*attempt, *memory)?);
            }
        }
        Ok(())
    }

    // Lets `review` change the grants. Nothing is admitted meanwhile.
    pub(crate) fn review_grants(
        &self,
        review: impl FnOnce(&StateRoot, &mut BTreeMap<AttemptId, Grant>, GrantRoom) -> Result<()>,
    ) -> Result<()> {
        let mut shares = sync::lock(&self.shares);
        if shares.grants.is_empty() {
            self.publish_shortage(Shortage::default());
            return Ok(());
        }

        let room = self.room_beside(&shares)?;
        // While what is reserved can't be read, nobody gets more.
        let reserved = shares
            .worker
            .zip(shares.beside(Share::Worker))
            .map_or(room.memory_mib, |(worker, beside)| {
                (worker + beside).memory_mib
            });
        shares
            .refused
            .retain(|_, refused| refused.at.elapsed() < REFUSED_TTL);
        let starting: u64 = shares
            .refused
            .values()
            .map(|refused| refused.needed_mib)
            .sum();
        let headroom = room.headroom_mib();
        let unpromised = room
            .memory_mib
            .saturating_sub(reserved)
            .saturating_sub(headroom);
        // Others on this host may use what Capsid hasn't promised.
        let taken: u64 = shares.grants.values().map(Grant::taken_mib).sum();
        let unused = taken.saturating_add(room.available_mib.saturating_sub(headroom));
        let shared = unpromised.min(unused);
        let free = shared.saturating_sub(shares.granted_mib());
        // Those that run get no more before the others could start.
        let room = GrantRoom {
            shared_mib: shared.saturating_sub(starting),
            relief_mib: headroom,
        };
        review(&self.root, &mut shares.grants, room)?;
        self.publish_shortage(grants::shortage(
            &shares.grants,
            starting.saturating_sub(free),
        ));
        Ok(())
    }

    fn publish_shortage(&self, shortage: Shortage) {
        self.shortage.send_if_modified(|published| {
            let changed = *published != shortage;
            *published = shortage;
            changed
        });
    }

    // What the instances that reserved less than their size lack.
    pub fn watch_shortage(&self) -> watch::Receiver<Shortage> {
        self.shortage.subscribe()
    }

    // The memory that everything on this host reserves.
    pub(crate) fn reserved_mib(&self) -> u64 {
        let shares = sync::lock(&self.shares);
        let worker = shares.worker.unwrap_or_default();
        let beside = shares.beside(Share::Worker).unwrap_or_default();
        (worker + beside).memory_mib
    }

    // What everything on this host but `share` holds.
    pub fn beside(&self, share: Share) -> Option<Reservations> {
        Some(sync::lock(&self.shares).beside(share)? + self.uploads.reservations())
    }

    // Adds `needed` to what `share` holds now, if the host has room for both.
    // The lock keeps the two owners from taking the same room.
    pub fn admit(&self, share: Share, held: Reservations, needed: Reservations) -> Result<()> {
        self.admit_beside(&mut sync::lock(&self.shares), share, held, needed, 0)
    }

    // The same for an attempt of the worker, which may need `filled_mib` at once
    // beyond what it reserves, and is granted that.
    pub(crate) fn admit_attempt(
        &self,
        attempt: AttemptId,
        held: Reservations,
        needed: Reservations,
        filled_mib: u64,
    ) -> Result<()> {
        let mut shares = sync::lock(&self.shares);
        let admitted = self.admit_beside(&mut shares, Share::Worker, held, needed, filled_mib);
        match &admitted {
            Ok(()) => {
                shares.refused.remove(&attempt);
                if filled_mib > 0 {
                    shares
                        .grants
                        .insert(attempt, Grant::starting(needed, filled_mib));
                }
            }
            Err(error) if error.pending() == Some(PendingReason::MemoryCapacity) => {
                shares.refused.insert(
                    attempt,
                    Refused {
                        needed_mib: needed.memory_mib.saturating_add(filled_mib),
                        at: Instant::now(),
                    },
                );
            }
            Err(_) => {}
        }
        admitted
    }

    fn admit_beside(
        &self,
        shares: &mut Shares,
        share: Share,
        held: Reservations,
        needed: Reservations,
        filled_mib: u64,
    ) -> Result<()> {
        let total = shares
            .beside(share)
            .ok_or_else(|| Error::from(PendingReason::ReservationsUnavailable))?
            + self.uploads.reservations()
            + held;
        let room = self.room_beside(shares)?.with_grant(filled_mib);
        match room.shortage(total + needed, needed) {
            Some(Resource::Disk) => return Err(Error::from(PendingReason::DiskCapacity)),
            Some(_) => return Err(Error::from(PendingReason::MemoryCapacity)),
            None => {}
        }

        let available = capsid_host::available_disk_bytes(&self.root)?;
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
        let disk = DiskSpace::of(&self.root)?;
        let reserved = bytes
            .checked_next_multiple_of(disk.block_bytes)
            .ok_or_else(|| Error::invalid("the artifact is too large"))?;
        if !held.fits_disk(disk.available_bytes, reserved) {
            return Err(Error::storage_full(
                "insufficient unreserved disk capacity for artifact staging and cleanup headroom",
            ));
        }
        Ok(self.uploads.claim(bytes, reserved))
    }
}

#[derive(Clone, Default)]
struct UploadBudget {
    pending: Arc<AtomicU64>,
}

impl UploadBudget {
    fn reservations(&self) -> Reservations {
        Reservations {
            disk_bytes: self.pending.load(Ordering::Acquire),
            ..Reservations::default()
        }
    }

    fn claim(&self, bytes: u64, reserved: u64) -> UploadAllocation {
        self.pending.fetch_add(reserved, Ordering::AcqRel);
        UploadAllocation {
            pending: Arc::clone(&self.pending),
            bytes,
            reserved,
        }
    }
}

pub struct UploadAllocation {
    pending: Arc<AtomicU64>,

    bytes: u64,

    reserved: u64,
}

impl UploadAllocation {
    pub fn preallocate(self, file: &File) -> Result<()> {
        // Dropping self releases only a future promise. The allocated blocks
        // already reduce free space before an admission reader can observe zero.
        disk::reserve(file, self.bytes, "artifact staging")
    }
}

impl Drop for UploadAllocation {
    fn drop(&mut self) {
        self.pending.fetch_sub(self.reserved, Ordering::AcqRel);
    }
}
