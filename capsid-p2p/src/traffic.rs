use std::{sync::Mutex, time::Duration};

use capsid_core::{
    len_u64, sync,
    units::{KIB, SECOND_MS, bytes_usize},
};
use tokio::time::Instant;

// A rate refills its allowance this many times a second, a `QUANTUM_INTERVAL` apart.
const QUANTA_PER_SECOND: u64 = 50;

pub(crate) const QUANTUM_INTERVAL: Duration = Duration::from_millis(SECOND_MS / QUANTA_PER_SECOND);

const RATE_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) const IO_CHUNK: usize = bytes_usize(16 * KIB);

// The bytes one quantum allows at `bytes_per_second`.
pub(crate) fn quantum_bytes(bytes_per_second: u64) -> u64 {
    bytes_per_second / QUANTA_PER_SECOND
}

// At most `limit` of the `available` bytes; an allowance too large for a
// `usize` is larger than any limit.
pub(crate) fn grant(available: u64, limit: usize) -> usize {
    usize::try_from(available).map_or(limit, |available| available.min(limit))
}

pub(crate) struct Traffic {
    capacity: u64,

    state: Mutex<State>,
}

struct State {
    bytes: u64,

    next: Instant,
}

impl Traffic {
    pub(crate) fn new(bytes_per_second: u64) -> Self {
        let capacity = quantum_bytes(bytes_per_second);
        Self {
            capacity,
            state: Mutex::new(State {
                bytes: capacity,
                next: Instant::now() + QUANTUM_INTERVAL,
            }),
        }
    }

    pub(crate) fn take(&self, maximum: usize) -> (usize, Instant) {
        let mut state = sync::lock(&self.state);
        let now = Instant::now();
        if now >= state.next {
            state.bytes = self.capacity;
            state.next = now + QUANTUM_INTERVAL;
        }

        let count = grant(state.bytes, maximum.min(IO_CHUNK));
        state.bytes -= len_u64(count);
        (count, state.next)
    }

    pub(crate) fn refund(&self, bytes: usize) {
        let mut state = sync::lock(&self.state);
        state.bytes = state
            .bytes
            .saturating_add(len_u64(bytes))
            .min(self.capacity);
    }
}

// Counts what one second admits.
pub(crate) struct Rate {
    since: Instant,

    count: u32,
}

impl Rate {
    pub(crate) fn accept(&mut self, maximum: u32) -> bool {
        if self.since.elapsed() >= RATE_INTERVAL {
            self.since = Instant::now();
            self.count = 0;
        }

        if self.count >= maximum {
            return false;
        }

        self.count += 1;
        true
    }
}

impl Default for Rate {
    fn default() -> Self {
        Self {
            since: Instant::now(),
            count: 0,
        }
    }
}
