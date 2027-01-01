use std::{
    collections::BTreeMap,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use capsid_core::{
    ErrorReport as _, IgnoreNotFound,
    diagnostic::{self, RepeatedBy},
    len_u64,
    procfs::{self, GroupMemory},
    units::MIB,
};
use capsid_error::{Error, Result};
use capsid_host::{AttemptDir, StateRoot, systemd::Units};
use capsid_model::{AttemptId, InstanceSpec, Runtime, load::Shortage, time::UnixMillis};
use capsid_placement::reservation::Reservations;

use crate::{admission::reserved_memory, budget::HostBudget};

// A guest fills some hundred MiB in this time, so it rarely reaches what it has
// while there is more.
const REVIEW_INTERVAL: Duration = Duration::from_millis(250);

// How long a restored guest keeps what its checkpoint fills before it has used
// that much.
const FILL_GRACE: Duration = Duration::from_secs(30);

// The kernel slows a guest at its limit in steps of up to 2 s.
const STALL_GRACE: Duration = Duration::from_secs(3);

const STALL_NOTICE_DELAY: Duration = Duration::from_secs(1);

// A guest that nobody used for this long gives memory back before others.
const IDLE_GRACE: Duration = Duration::from_secs(15);

// How often a guest drops its page cache for others at most.
const CACHE_INTERVAL: Duration = Duration::from_mins(1);

// How long a guest takes to return what it dropped, which it reports to the VMM
// every 2 s.
const CACHE_GRACE: Duration = Duration::from_secs(3);

// A guest with less beyond its reserve keeps its page cache.
const MIN_CACHE_MIB: u64 = 64;

// What a guest that falls asleep or stops gets beyond what it had, since it
// can't do either while it stands still.
const LAST_STEPS_MIB: u64 = 256;

// What a guest gets beyond what it uses.
const SPARE_MIB: u64 = 256;

// The memory that attempts may have beyond what they reserved.
#[derive(Debug, Clone, Copy)]
pub(crate) struct GrantRoom {
    pub(crate) shared_mib: u64,

    // Only for those that leave.
    pub(crate) relief_mib: u64,
}

// What an attempt asks of the host.
#[derive(Clone, Copy)]
pub(crate) struct Claim {
    pub(crate) needed: Reservations,

    // Whether its guest has a page cache of its own, which it can drop.
    page_cache: bool,
}

impl Claim {
    pub(crate) fn of(spec: &InstanceSpec) -> Result<Self> {
        Ok(Self {
            needed: reserved_memory(spec)?,
            page_cache: spec.runtime == Runtime::Firecracker,
        })
    }
}

// The memory of an attempt that reserved less than its size, with what runs
// beside its guest.
pub(crate) struct Grant {
    reserved_mib: u64,

    size_mib: u64,

    page_cache: bool,

    pub(crate) granted_mib: u64,

    used_mib: u64,

    // What the host wrote to its swap for want of room.
    swapped_mib: u64,

    // Since when it stands still for want of memory.
    stalled_since: Option<UnixMillis>,

    // What it would get beyond that if there were room for all.
    missing_mib: u64,

    // Whether its unit is there, whose limit can change.
    live: bool,

    // How often the kernel slowed it for being at its limit, and when it last
    // did.
    slowed: u64,

    slowed_at: Option<Instant>,

    fills_until: Option<Instant>,

    tracked_at: Instant,

    // Nobody used it of late.
    idle: bool,

    // What it had when it began to fall asleep or to stop, while it does.
    leaves_with_mib: Option<u64>,

    // When it was last asked to drop its page cache.
    asked_at: Option<Instant>,
}

impl Grant {
    fn new(claim: Claim, granted_mib: u64) -> Self {
        let reserved_mib = claim.needed.memory_mib;
        let size_mib = reserved_mib.saturating_add(claim.needed.burst_mib);
        Self {
            reserved_mib,
            size_mib,
            page_cache: claim.page_cache,
            granted_mib: granted_mib.clamp(reserved_mib, size_mib),
            used_mib: 0,
            swapped_mib: 0,
            stalled_since: None,
            missing_mib: 0,
            live: false,
            slowed: 0,
            slowed_at: None,
            fills_until: None,
            tracked_at: Instant::now(),
            idle: false,
            leaves_with_mib: None,
            asked_at: None,
        }
    }

    // For an attempt that starts with `filled_mib` more than it reserved.
    pub(crate) fn starting(claim: Claim, filled_mib: u64) -> Self {
        Self {
            fills_until: (filled_mib > 0).then(|| Instant::now() + FILL_GRACE),
            ..Self::new(claim, claim.needed.memory_mib.saturating_add(filled_mib))
        }
    }

    // For an attempt that an earlier daemon started, which has what its unit
    // may take.
    pub(crate) fn found(units: &Units, attempt: AttemptId, claim: Claim) -> Result<Self> {
        let granted = units.granted_memory_mib(attempt).ignore_not_found()?;
        Ok(Self::new(claim, granted.unwrap_or(claim.needed.memory_mib)))
    }

    pub(crate) fn beyond_mib(&self) -> u64 {
        self.granted_mib.saturating_sub(self.reserved_mib)
    }

    // What it uses beyond what it reserved.
    pub(crate) fn taken_mib(&self) -> u64 {
        self.used_mib.saturating_sub(self.reserved_mib)
    }

    // What the guest holds. What it lost to the swap, it lost for want of room,
    // so that is no reason to give it less.
    fn held_mib(&self) -> u64 {
        self.used_mib.saturating_add(self.swapped_mib)
    }

    // `None` before its unit is there, and once it is gone.
    fn observe(&mut self, memory: Option<GroupMemory>) {
        self.live = memory.is_some();
        let Some(memory) = memory else {
            return;
        };
        self.used_mib = memory.used_bytes().div_ceil(MIB);
        self.swapped_mib = memory.swapped_bytes.div_ceil(MIB);
        if memory.slowed > self.slowed {
            self.slowed_at = Some(Instant::now());
        }

        self.slowed = memory.slowed;
    }

    // Whether it is used, and whether it is about to leave.
    fn follow(&mut self, directory: &AttemptDir) -> Result<()> {
        let busy: Option<UnixMillis> =
            capsid_host::read_json(&directory.busy()).ignore_not_found()?;
        self.idle = self.tracked_at.elapsed() >= IDLE_GRACE
            && busy.is_none_or(|at| UnixMillis::now().duration_since(at) >= IDLE_GRACE);
        let leaves =
            directory.checkpoint_intent().try_exists()? || directory.stop().try_exists()?;
        self.leaves_with_mib = leaves.then(|| self.leaves_with_mib.unwrap_or(self.granted_mib));
        Ok(())
    }

    fn fills(&self) -> bool {
        self.fills_until.is_some_and(|until| Instant::now() < until)
    }

    // What it would have if there were room for all. Small changes aren't worth
    // a call of systemd.
    fn wanted_mib(&self) -> u64 {
        if !self.live {
            return self.granted_mib;
        }

        if let Some(mib) = self.leaves_with_mib {
            return mib;
        }

        let wanted = self
            .held_mib()
            .saturating_add(SPARE_MIB)
            .clamp(self.reserved_mib, self.size_mib);
        let near = wanted.saturating_sub(SPARE_MIB / 2)..=wanted.saturating_add(SPARE_MIB);
        if near.contains(&self.granted_mib) || self.fills() && self.granted_mib > wanted {
            self.granted_mib
        } else {
            wanted
        }
    }

    // What it can't give back without standing still.
    fn kept_mib(&self) -> u64 {
        if self.fills() || !self.live {
            return self.granted_mib;
        }

        if let Some(mib) = self.leaves_with_mib {
            return mib;
        }
        self.granted_mib.min(self.held_mib()).max(self.reserved_mib)
    }

    // Whether others should make room for it. An idle guest does with what it
    // has, unless it stands still.
    fn lacks(&self) -> bool {
        self.missing_mib > 0 && (!self.idle || self.stalled_since.is_some())
    }

    fn asked_within(&self, time: Duration) -> bool {
        self.asked_at.is_some_and(|asked| asked.elapsed() < time)
    }

    // Whether its page cache may be worth something to others.
    fn has_cache(&self) -> bool {
        self.page_cache
            && self.live
            && self.leaves_with_mib.is_none()
            && self.stalled_since.is_none()
            && self.taken_mib() >= MIN_CACHE_MIB
            && !self.asked_within(CACHE_INTERVAL)
    }

    fn settle(&mut self) {
        self.missing_mib = self.wanted_mib().saturating_sub(self.granted_mib);
        let stalled = self.granted_mib < self.size_mib
            && self.missing_mib > 0
            && self
                .slowed_at
                .is_some_and(|slowed| slowed.elapsed() < STALL_GRACE);
        self.stalled_since = if stalled {
            self.stalled_since.or_else(|| Some(UnixMillis::now()))
        } else {
            None
        };
    }
}

// What the attempts lack, beside `starting_mib` that others need to start. A
// stall that ends sooner isn't worth telling of, and nobody has to make room
// while idle guests still give theirs back.
pub(crate) fn shortage(grants: &BTreeMap<AttemptId, Grant>, starting_mib: u64) -> Shortage {
    let now = UnixMillis::now();
    let returning = grants
        .values()
        .any(|grant| grant.idle && grant.asked_within(CACHE_GRACE));
    let missing_mib = if returning {
        0
    } else {
        grants
            .values()
            .filter(|grant| grant.lacks())
            .map(|grant| grant.missing_mib)
            .fold(starting_mib, u64::saturating_add)
    };
    Shortage {
        missing_mib,
        stalled: grants
            .iter()
            .filter_map(|(attempt, grant)| {
                let since = grant.stalled_since?;
                (now.duration_since(since) >= STALL_NOTICE_DELAY).then_some((*attempt, since))
            })
            .collect(),
    }
}

// Shares `room_mib` out, all the memory that these may have beyond what they
// reserved. Nobody loses what they use, and of the rest each gets as much as
// the others, or what it wants if that is less.
fn share_out(grants: &BTreeMap<AttemptId, Grant>, room_mib: u64) -> BTreeMap<AttemptId, u64> {
    let kept: u64 = grants
        .values()
        .map(|grant| grant.kept_mib() - grant.reserved_mib)
        .sum();
    let mut left = room_mib.saturating_sub(kept);
    let mut wanting: Vec<(u64, AttemptId, u64)> = grants
        .iter()
        .map(|(attempt, grant)| {
            let kept = grant.kept_mib();
            (grant.wanted_mib().saturating_sub(kept), *attempt, kept)
        })
        .collect();
    wanting.sort_unstable();
    let mut waiting = len_u64(wanting.len());
    let mut shares = BTreeMap::new();
    for (wanted, attempt, kept) in wanting {
        let given = wanted.min(left / waiting);
        left -= given;
        waiting -= 1;
        shares.insert(attempt, kept + given);
    }
    shares
}

// Adds what guests need to leave to their shares, out of `relief_mib`, which no
// other gets.
fn relieve(
    grants: &BTreeMap<AttemptId, Grant>,
    shares: &mut BTreeMap<AttemptId, u64>,
    relief_mib: u64,
) {
    let mut left = relief_mib;
    for (attempt, share) in shares {
        if let Some(grant) = grants.get(attempt)
            && grant.live
            && let Some(mib) = grant.leaves_with_mib
        {
            let given = LAST_STEPS_MIB
                .min(left)
                .min(grant.size_mib.saturating_sub(mib));
            left -= given;
            *share += given;
        }
    }
}

// Asks guests to drop their page cache while others lack memory: the idle ones
// first, and the others only once those have nothing left.
fn reclaim_cache(root: &StateRoot, grants: &mut BTreeMap<AttemptId, Grant>) -> Result<()> {
    if !grants.values().any(Grant::lacks)
        || grants.values().any(|grant| grant.asked_within(CACHE_GRACE))
    {
        return Ok(());
    }

    let idle = grants.values().any(|grant| grant.has_cache() && grant.idle);
    for (attempt, grant) in grants
        .iter_mut()
        .filter(|(_, grant)| grant.has_cache() && grant.idle == idle)
    {
        capsid_host::atomic_json(&root.attempt(*attempt).drop_cache(), &true)?;
        grant.asked_at = Some(Instant::now());
    }
    Ok(())
}

// Gives memory to the attempts that reserved less than their size and takes it
// back, from a thread of its own, since the worker's may wait for a launch. It
// ends once the returned sender is gone.
pub(crate) fn start(units: Units, budget: HostBudget) -> mpsc::Sender<()> {
    let (running, ended) = mpsc::channel();
    thread::spawn(move || {
        let mut failures = RepeatedBy::default();
        while ended.recv_timeout(REVIEW_INTERVAL) == Err(mpsc::RecvTimeoutError::Timeout) {
            if let Err(error) = budget.review_grants(|root, grants, room| {
                review(&units, root, grants, room, &mut failures);
                reclaim_cache(root, grants)
            }) {
                diagnostic::error!("memory grants: {}", error.report());
            }
        }
    });
    running
}

fn review(
    units: &Units,
    root: &StateRoot,
    grants: &mut BTreeMap<AttemptId, Grant>,
    room: GrantRoom,
    failures: &mut RepeatedBy<AttemptId>,
) {
    failures.retain(|attempt| grants.contains_key(attempt));
    for (attempt, grant) in grants.iter_mut() {
        let observed = procfs::cgroup_memory(&units.cgroup_directory(*attempt))
            .ignore_not_found()
            .map_err(Error::from)
            .and_then(|memory| {
                grant.observe(memory);
                grant.follow(&root.attempt(*attempt))
            });
        let failure = observed.err().map(|error| error.report().to_string());
        failures.update(*attempt, "the memory of a sandbox's unit", failure);
    }

    let mut shares = share_out(grants, room.shared_mib);
    relieve(grants, &mut shares, room.relief_mib);
    let mut changes: Vec<_> = shares
        .into_iter()
        .filter(|(attempt, share)| {
            grants
                .get(attempt)
                .is_some_and(|grant| grant.granted_mib != *share)
        })
        .collect();
    // What some give back comes first, so that all of them together never have
    // more than there is.
    changes.sort_by_key(|(attempt, share)| {
        grants
            .get(attempt)
            .is_none_or(|grant| grant.granted_mib < *share)
    });
    for (attempt, share) in changes {
        let Some(grant) = grants.get_mut(&attempt) else {
            continue;
        };
        match units.grant_memory(attempt, share) {
            Ok(()) => grant.granted_mib = share,
            Err(error) if share > grant.granted_mib => {
                diagnostic::warning!("attempt {attempt} gets no more memory: {}", error.report());
            }
            Err(error) => {
                diagnostic::warning!("attempt {attempt} gives no memory back: {}", error.report());
                // What it still has isn't there for others.
                break;
            }
        }
    }

    for grant in grants.values_mut() {
        grant.settle();
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    fn grant(reserved: u64, size: u64, granted: u64, used: u64) -> Grant {
        Grant {
            used_mib: used,
            live: true,
            ..Grant::new(
                Claim {
                    needed: Reservations {
                        memory_mib: reserved,
                        burst_mib: size - reserved,
                        disk_bytes: 0,
                    },
                    page_cache: true,
                },
                granted,
            )
        }
    }

    #[test]
    fn test_grants_never_pass_the_room_nor_fall_below_what_is_reserved_or_used() -> Result {
        let grants: BTreeMap<AttemptId, Grant> = [
            grant(512, 2048, 512, 512),
            grant(512, 2048, 1500, 1480),
            grant(512, 2048, 1800, 300),
            grant(512, 1024, 512, 100),
        ]
        .into_iter()
        .map(|grant| (AttemptId::new(), grant))
        .collect();
        for room in [968, 1000, 1200, 4096] {
            let shares = share_out(&grants, room);
            let beyond: u64 = shares.values().map(|share| share - 512).sum();
            assert!(beyond <= room, "{beyond} of {room}");
            for (attempt, grant) in &grants {
                let share = shares.get(attempt).ok_or("a sandbox without a share")?;
                assert!(*share >= grant.reserved_mib && *share <= grant.size_mib);
                assert!(*share >= grant.used_mib.min(grant.granted_mib));
            }
        }

        // With room for all, whoever ran into the limit gets more, and whoever
        // shrank gives back.
        let shares: Vec<_> = grants
            .iter()
            .zip(share_out(&grants, 4096).into_values())
            .map(|((_, grant), share)| (grant.used_mib, share))
            .collect();
        assert!(shares.contains(&(512, 768)));
        assert!(shares.contains(&(300, 556)));
        Ok(())
    }
}
