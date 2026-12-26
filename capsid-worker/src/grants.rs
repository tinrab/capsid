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
use capsid_error::Result;
use capsid_host::systemd::Units;
use capsid_model::{AttemptId, load::Shortage, time::UnixMillis};
use capsid_placement::reservation::Reservations;

use crate::budget::HostBudget;

// A guest fills some hundred MiB in this time, so it rarely reaches what it has
// while there is more.
const REVIEW_INTERVAL: Duration = Duration::from_millis(250);

// How long a restored guest keeps what its checkpoint fills before it has used
// that much.
const FILL_GRACE: Duration = Duration::from_secs(30);

// The kernel slows a guest at its limit in steps of up to 2 s.
const STALL_GRACE: Duration = Duration::from_secs(3);

const STALL_NOTICE_DELAY: Duration = Duration::from_secs(1);

// What a guest gets beyond what it uses.
const SPARE_MIB: u64 = 256;

// The memory of an attempt that reserved less than its size, with what runs
// beside its guest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grant {
    pub reserved_mib: u64,

    pub size_mib: u64,

    pub granted_mib: u64,

    pub used_mib: u64,

    // Since when it stands still for want of memory.
    pub stalled_since: Option<UnixMillis>,

    // What it would get beyond that if there were room for all.
    pub missing_mib: u64,

    // Whether its unit is there, whose limit can change.
    live: bool,

    // How often the kernel slowed it for being at its limit, and when it last
    // did.
    slowed: u64,

    slowed_at: Option<Instant>,

    fills_until: Option<Instant>,
}

impl Grant {
    fn new(memory: Reservations, granted_mib: u64) -> Self {
        let size_mib = memory.memory_mib.saturating_add(memory.burst_mib);
        Self {
            reserved_mib: memory.memory_mib,
            size_mib,
            granted_mib: granted_mib.clamp(memory.memory_mib, size_mib),
            used_mib: 0,
            stalled_since: None,
            missing_mib: 0,
            live: false,
            slowed: 0,
            slowed_at: None,
            fills_until: None,
        }
    }

    // For an attempt that starts with `filled_mib` more than it reserved.
    pub(crate) fn starting(memory: Reservations, filled_mib: u64) -> Self {
        Self {
            fills_until: (filled_mib > 0).then(|| Instant::now() + FILL_GRACE),
            ..Self::new(memory, memory.memory_mib.saturating_add(filled_mib))
        }
    }

    // For an attempt that an earlier daemon started, which has what its unit
    // may take.
    pub(crate) fn found(units: &Units, attempt: AttemptId, memory: Reservations) -> Result<Self> {
        let granted = units.granted_memory_mib(attempt).ignore_not_found()?;
        Ok(Self::new(memory, granted.unwrap_or(memory.memory_mib)))
    }

    pub(crate) fn beyond_mib(&self) -> u64 {
        self.granted_mib.saturating_sub(self.reserved_mib)
    }

    // What it uses beyond what it reserved.
    pub(crate) fn taken_mib(&self) -> u64 {
        self.used_mib.saturating_sub(self.reserved_mib)
    }

    // `None` before its unit is there, and once it is gone.
    fn observe(&mut self, memory: Option<GroupMemory>) {
        self.live = memory.is_some();
        let Some(memory) = memory else {
            return;
        };
        self.used_mib = memory.used_bytes().div_ceil(MIB);
        if memory.slowed > self.slowed {
            self.slowed_at = Some(Instant::now());
        }

        self.slowed = memory.slowed;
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

        let wanted = self
            .used_mib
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
        self.granted_mib.min(self.used_mib).max(self.reserved_mib)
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

// A stall that ends sooner isn't worth telling of.
pub(crate) fn shortage(grants: &BTreeMap<AttemptId, Grant>) -> Shortage {
    let now = UnixMillis::now();
    Shortage {
        missing_mib: grants.values().map(|grant| grant.missing_mib).sum(),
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

// Gives memory to the attempts that reserved less than their size and takes it
// back, from a thread of its own, since the worker's may wait for a launch. It
// ends once the returned sender is gone.
pub(crate) fn start(units: Units, budget: HostBudget) -> mpsc::Sender<()> {
    let (running, ended) = mpsc::channel();
    thread::spawn(move || {
        let mut failures = RepeatedBy::default();
        while ended.recv_timeout(REVIEW_INTERVAL) == Err(mpsc::RecvTimeoutError::Timeout) {
            if let Err(error) = budget.review_grants(|grants, room_mib| {
                review(&units, grants, room_mib, &mut failures);
            }) {
                diagnostic::error!("memory grants: {}", error.report());
            }
        }
    });
    running
}

fn review(
    units: &Units,
    grants: &mut BTreeMap<AttemptId, Grant>,
    room_mib: u64,
    failures: &mut RepeatedBy<AttemptId>,
) {
    failures.retain(|attempt| grants.contains_key(attempt));
    for (attempt, grant) in grants.iter_mut() {
        let observed = procfs::cgroup_memory(&units.cgroup_directory(*attempt)).ignore_not_found();
        let failure = match observed {
            Ok(memory) => {
                grant.observe(memory);
                None
            }
            Err(error) => Some(error.report().to_string()),
        };
        failures.update(*attempt, "the memory of a sandbox's unit", failure);
    }

    let mut changes: Vec<_> = share_out(grants, room_mib)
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
                Reservations {
                    memory_mib: reserved,
                    burst_mib: size - reserved,
                    disk_bytes: 0,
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
