use std::time::{Duration, Instant};

// Periodic work that runs at most once per interval, the first time at once.
#[derive(Debug)]
pub struct Every {
    interval: Duration,

    last: Option<Instant>,
}

impl Every {
    pub const fn new(interval: Duration) -> Self {
        Self {
            interval,
            last: None,
        }
    }

    // Whether the interval passed since the last time this returned true.
    pub fn due(&mut self) -> bool {
        if self.last.is_some_and(|last| last.elapsed() < self.interval) {
            return false;
        }

        self.last = Some(Instant::now());
        true
    }
}
