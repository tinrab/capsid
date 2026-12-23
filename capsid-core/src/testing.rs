use std::{error, result, time::Duration};

use crate::conversion::len_u64;

pub type Result<T = (), E = Box<dyn error::Error>> = result::Result<T, E>;

// A small generator for simulations, so that a seed always plays the same
// schedule.
#[derive(Debug)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        // Spreads neighboring seeds; a state of zero would stay zero.
        Self(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)
    }

    pub fn below(&mut self, count: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % count.max(1)
    }

    // An index into a list of `count` items.
    pub fn index(&mut self, count: usize) -> usize {
        usize::try_from(self.below(len_u64(count))).unwrap_or_default()
    }

    pub fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }

    pub fn millis(&mut self, low: u64, high: u64) -> Duration {
        Duration::from_millis(low + self.below(high - low + 1))
    }
}
