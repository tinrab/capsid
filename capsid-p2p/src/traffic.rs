use std::{
    sync::{Mutex, PoisonError},
    time::Duration,
};

use tokio::time::Instant;

pub(crate) const QUANTUM: Duration = Duration::from_millis(20);
pub(crate) const IO_CHUNK: usize = 16 * 1024;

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
        let capacity = bytes_per_second / 50;
        Self {
            capacity,
            state: Mutex::new(State {
                bytes: capacity,
                next: Instant::now() + QUANTUM,
            }),
        }
    }

    pub(crate) fn take(&self, maximum: usize) -> (usize, Instant) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        if now >= state.next {
            state.bytes = self.capacity;
            state.next = now + QUANTUM;
        }

        let count = state.bytes.min(maximum.min(IO_CHUNK) as u64) as usize;
        state.bytes -= count as u64;
        (count, state.next)
    }

    pub(crate) fn refund(&self, bytes: usize) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.bytes = state.bytes.saturating_add(bytes as u64).min(self.capacity);
    }
}
