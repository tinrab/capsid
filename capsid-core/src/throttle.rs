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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_every_is_due_once_per_interval() {
        let mut every = Every::new(Duration::from_secs(3600));
        assert!(every.due());
        assert!(!every.due());
        let mut always = Every::new(Duration::ZERO);
        assert!(always.due());
        assert!(always.due());
    }
}
