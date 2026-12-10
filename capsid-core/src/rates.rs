use std::{collections::HashMap, hash::Hash, sync::Mutex, time::Instant};

use crate::{millis, sync, units::MINUTE_MS};

// One request, in thousandths of a request, so that a bucket refills
// between whole requests.
const REQUEST: u64 = 1000;

struct Bucket {
    held: u64,

    at: Instant,
}

// Token buckets that each hold a minute of requests.
pub struct Buckets<K>(Mutex<HashMap<K, Bucket>>);

impl<K> Default for Buckets<K> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

impl<K: Copy + Eq + Hash> Buckets<K> {
    // Takes a request from every bucket, or from none: the error names the
    // first bucket that is empty and the milliseconds until it holds one.
    pub fn take(&self, keys: &[(K, u32)], now: Instant) -> Result<(), (usize, u64)> {
        let mut buckets = sync::lock(&self.0);
        for (index, (key, per_minute)) in keys.iter().enumerate() {
            let per_minute = u64::from(*per_minute);
            let capacity = per_minute.saturating_mul(REQUEST);
            let bucket = buckets.entry(*key).or_insert(Bucket {
                held: capacity,
                at: now,
            });
            let elapsed = millis(now.duration_since(bucket.at));
            let refilled = elapsed.saturating_mul(per_minute).saturating_mul(REQUEST) / MINUTE_MS;
            bucket.held = bucket.held.saturating_add(refilled).min(capacity);
            bucket.at = now;
            if bucket.held < REQUEST {
                let missing = REQUEST - bucket.held;
                return Err((
                    index,
                    missing.saturating_mul(MINUTE_MS).div_ceil(capacity.max(1)),
                ));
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
    use std::time::Duration;

    use super::*;

    #[test]
    fn test_a_bucket_holds_a_minute_of_requests_and_refills_over_it() {
        let rates = Buckets::default();
        let key = 1;
        let start = Instant::now();
        for _ in 0..60 {
            assert!(rates.take(&[(key, 60)], start).is_ok());
        }
        assert_eq!(rates.take(&[(key, 60)], start), Err((0, 1000)));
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
        assert_eq!(rates.take(&[(other, 1)], start), Err((0, 60_000)));
    }

    #[test]
    fn test_a_request_takes_from_every_level_or_from_none() {
        let rates = Buckets::default();
        let (parent, child) = (3, 4);
        let start = Instant::now();
        assert!(rates.take(&[(parent, 2), (child, 1)], start).is_ok());
        assert_eq!(
            rates.take(&[(parent, 2), (child, 1)], start),
            Err((1, 60_000))
        );
        // The refused request left the parent's second request in its bucket.
        assert!(rates.take(&[(parent, 2)], start).is_ok());
        assert_eq!(rates.take(&[(parent, 2)], start), Err((0, 30_000)));
    }
}
