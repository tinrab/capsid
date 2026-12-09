use std::{fs, sync::Mutex};

use capsid_core::sync::lock;

use crate::error::{Error, Result};

// The share of the host's memory that isolate heaps may hold; the rest is
// for the host itself and for what V8 allocates outside the heap.
const HEAP_PERCENT: u64 = 75;

// The isolate heap budget of a host with `MemTotal` in `/proc/meminfo`.
pub(crate) fn host_budget_mib() -> Result<u64> {
    let meminfo = fs::read_to_string("/proc/meminfo")?;
    let total_kib: u64 = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))
        .and_then(|value| value.trim().trim_end_matches("kB").trim().parse().ok())
        .ok_or(Error::Invalid("/proc/meminfo has no MemTotal"))?;
    Ok(total_kib / 1024 * HEAP_PERCENT / 100)
}

// The heap that the executors' isolates share: the sum of their memory
// limits stays under the budget.
pub(crate) struct Heap {
    budget_mib: u64,

    held_mib: Mutex<u64>,
}

impl Heap {
    pub(crate) fn new(budget_mib: u64) -> Self {
        Self {
            budget_mib,
            held_mib: Mutex::new(0),
        }
    }

    pub(crate) fn budget_mib(&self) -> u64 {
        self.budget_mib
    }

    pub(crate) fn reserve(&self, mib: u64) -> bool {
        let mut held = lock(&self.held_mib);
        if held.saturating_add(mib) > self.budget_mib {
            return false;
        }

        *held += mib;
        true
    }

    pub(crate) fn release(&self, mib: u64) {
        let mut held = lock(&self.held_mib);
        *held = held.saturating_sub(mib);
    }
}
