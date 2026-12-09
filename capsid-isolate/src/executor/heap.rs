use std::sync::Mutex;

use capsid_core::{procfs, sync::lock};

use crate::error::Result;

// The share of the host's memory that isolate heaps may hold; the rest is
// for the host itself and for what V8 allocates outside the heap.
const HEAP_PERCENT: u64 = 75;

pub(crate) fn host_budget_mib() -> Result<u64> {
    Ok(procfs::meminfo()?.total_mib * HEAP_PERCENT / 100)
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
