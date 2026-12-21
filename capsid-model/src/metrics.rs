use std::time::Duration;

use capsid_core::{millis, units::SECOND_MS};
use serde::{Deserialize, Serialize};

// The upper ends of the buckets, from a quick answer to half an hour of setup.
pub const BOUNDS_MS: [u64; 12] = [
    50,
    100,
    250,
    500,
    SECOND_MS,
    2_500,
    5 * SECOND_MS,
    10 * SECOND_MS,
    30 * SECOND_MS,
    60 * SECOND_MS,
    300 * SECOND_MS,
    1_800 * SECOND_MS,
];

// How long things took, as a histogram.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Times {
    pub sum_ms: u64,

    // Each thing is in one of them; the last is for what took longer.
    pub counts: [u64; BOUNDS_MS.len() + 1],
}

impl Times {
    pub fn of(took: Duration) -> Self {
        let mut times = Self::default();
        times.observe(took);
        times
    }

    pub fn observe(&mut self, took: Duration) {
        let took = millis(took);
        self.sum_ms = self.sum_ms.saturating_add(took);
        self.counts[BOUNDS_MS.partition_point(|bound| *bound < took)] += 1;
    }

    pub fn add(&mut self, other: &Self) {
        self.sum_ms = self.sum_ms.saturating_add(other.sum_ms);
        for (count, more) in self.counts.iter_mut().zip(other.counts) {
            *count += more;
        }
    }

    pub fn count(&self) -> u64 {
        self.counts.iter().sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_time_is_in_the_first_bucket_that_holds_it() {
        let mut times = Times::of(Duration::from_millis(50));
        times.observe(Duration::from_millis(51));
        times.observe(Duration::from_hours(2));
        assert_eq!((times.counts[0], times.counts[1]), (1, 1));
        assert_eq!(times.counts[BOUNDS_MS.len()], 1);
        let mut twice = times;
        twice.add(&times);
        assert_eq!((twice.count(), twice.sum_ms), (6, 2 * times.sum_ms));
    }
}
