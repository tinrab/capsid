use std::{
    collections::HashMap,
    hash::Hash,
    sync::Mutex,
    time::{Duration, Instant},
};

use crate::{millis, sync, units::MINUTE_MS};

// One request, in the units that a rate of one request a minute refills in a
// millisecond, so that no refill is rounded.
const REQUEST: u64 = MINUTE_MS;

struct Bucket {
    held: u64,

    at: Instant,
}

// The first bucket that holds no request, and the time until it holds one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Empty {
    pub index: usize,

    pub wait_ms: u64,
}

// Token buckets that each hold a minute of requests.
pub struct Buckets<K>(Mutex<HashMap<K, Bucket>>);

impl<K> Default for Buckets<K> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

impl<K: Copy + Eq + Hash> Buckets<K> {
    // Takes a request from every bucket, or from none.
    pub fn take(&self, keys: &[(K, u32)], now: Instant) -> Result<(), Empty> {
        let mut buckets = sync::lock(&self.0);
        for (index, (key, per_minute)) in keys.iter().enumerate() {
            let per_minute = u64::from(*per_minute);
            let capacity = per_minute.saturating_mul(REQUEST);
            let bucket = buckets.entry(*key).or_insert(Bucket {
                held: capacity,
                at: now,
            });
            let elapsed = millis(now.duration_since(bucket.at));
            bucket.held = bucket
                .held
                .saturating_add(elapsed.saturating_mul(per_minute))
                .min(capacity);
            // The part of a millisecond that didn't count yet counts next time.
            bucket.at += Duration::from_millis(elapsed);
            if bucket.held < REQUEST {
                return Err(Empty {
                    index,
                    wait_ms: (REQUEST - bucket.held).div_ceil(per_minute.max(1)),
                });
            }
        }

        for (key, _) in keys {
            if let Some(bucket) = buckets.get_mut(key) {
                bucket.held -= REQUEST;
            }
        }
        Ok(())
    }

    // Drops the buckets of keys that are gone.
    pub fn retain(&self, kept: impl Fn(&K) -> bool) {
        sync::lock(&self.0).retain(|key, _| kept(key));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn empty(index: usize, wait_ms: u64) -> Result<(), Empty> {
        Err(Empty { index, wait_ms })
    }

    #[test]
    fn test_a_bucket_holds_a_minute_of_requests_and_refills_over_it() {
        let rates = Buckets::default();
        let key = 1;
        let start = Instant::now();
        for _ in 0..60 {
            assert!(rates.take(&[(key, 60)], start).is_ok());
        }
        assert_eq!(rates.take(&[(key, 60)], start), empty(0, 1000));
        assert!(
            rates
                .take(&[(key, 60)], start + Duration::from_secs(1))
                .is_ok()
        );
        assert!(
            rates
                .take(&[(key, 60)], start + Duration::from_secs(1))
                .is_err()
        );
        let other = 2;
        assert!(rates.take(&[(other, 1)], start).is_ok());
        assert_eq!(rates.take(&[(other, 1)], start), empty(0, 60_000));
    }

    #[test]
    fn test_a_request_takes_from_every_level_or_from_none() {
        let rates = Buckets::default();
        let (parent, child) = (3, 4);
        let start = Instant::now();
        assert!(rates.take(&[(parent, 2), (child, 1)], start).is_ok());
        assert_eq!(
            rates.take(&[(parent, 2), (child, 1)], start),
            empty(1, 60_000)
        );
        // The refused request left the parent's second request in its bucket.
        assert!(rates.take(&[(parent, 2)], start).is_ok());
        assert_eq!(rates.take(&[(parent, 2)], start), empty(0, 30_000));
    }

    #[test]
    fn test_a_caller_that_keeps_asking_still_gets_its_refill() {
        let rates = Buckets::default();
        let start = Instant::now();
        let minute = Duration::from_secs(60);
        assert!(rates.take(&[(5, 1)], start).is_ok());
        let step = Duration::from_micros(50_500);
        let mut asked = step;
        while asked < minute {
            assert!(rates.take(&[(5, 1)], start + asked).is_err());
            asked += step;
        }
        assert!(rates.take(&[(5, 1)], start + minute).is_ok());
    }
}
