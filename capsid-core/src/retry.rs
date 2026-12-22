use std::time::Duration;

// The delay before each new try, which doubles up to `max` until the work
// succeeds and `reset` starts over.
#[derive(Debug, Clone)]
pub struct Backoff {
    initial: Duration,

    max: Duration,

    next: Duration,
}

impl Backoff {
    pub const fn new(initial: Duration, max: Duration) -> Self {
        Self {
            initial,
            max,
            next: initial,
        }
    }

    #[expect(
        clippy::should_implement_trait,
        reason = "a backoff never ends, so an iterator's `Option` would only add an unwrap"
    )]
    pub fn next(&mut self) -> Duration {
        let delay = self.next.min(self.max);
        self.next = delay.saturating_mul(2);
        delay
    }

    pub fn reset(&mut self) {
        self.next = self.initial;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_backoff_doubles_up_to_its_maximum_and_starts_over() {
        let mut backoff = Backoff::new(Duration::from_secs(1), Duration::from_secs(5));
        let delays: Vec<u64> = (0..5).map(|_| backoff.next().as_secs()).collect();
        assert_eq!(delays, [1, 2, 4, 5, 5]);
        backoff.reset();
        assert_eq!(backoff.next(), Duration::from_secs(1));
    }
}
