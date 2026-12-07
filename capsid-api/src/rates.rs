use std::{collections::HashMap, sync::Mutex, time::Instant};

use capsid_error::{Error, Result};
use capsid_model::{ProjectId, TokenId, access::Principal};

use crate::tokens::Caller;

// One request, in thousandths of a request, so that a bucket refills
// between whole requests.
const REQUEST: u64 = 1000;

const MINUTE_MS: u64 = 60 * 1000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Key {
    Project(ProjectId),

    Token(TokenId),
}

struct Bucket {
    held: u64,

    at: Instant,
}

// Token buckets for the request rates in project quotas. Each daemon keeps
// its own, so a client that spreads its requests over several controllers
// gets each one's rate.
#[derive(Default)]
pub(crate) struct Rates(Mutex<HashMap<Key, Bucket>>);

impl Rates {
    // Takes one request from the bucket of every level on the caller's path
    // that sets a rate, and from its token's bucket. Root, which has no
    // subject, and a caller across every project have no rate.
    pub(crate) fn admit(&self, caller: &Caller) -> Result<()> {
        let (Some(_), Some(terms)) = (&caller.subject, &caller.terms) else {
            return Ok(());
        };

        let mut wanted: Vec<(Key, u32, String)> = terms
            .rates(false)
            .map(|(index, rate)| {
                let level = &terms.levels[index];
                let who = level.path.as_ref().map_or_else(
                    || "a parent project".to_owned(),
                    |path| format!("project {path}"),
                );
                (Key::Project(level.project), rate, who)
            })
            .collect();
        if let Principal::Token { id, name } = &caller.principal
            && let Some(rate) = terms.rates(true).map(|(_, rate)| rate).min()
        {
            wanted.push((Key::Token(*id), rate, format!("token {name}")));
        }

        let keys: Vec<(Key, u32)> = wanted.iter().map(|(key, rate, _)| (*key, *rate)).collect();
        self.take(&keys, Instant::now()).map_err(|(index, wait)| {
            let (_, rate, who) = &wanted[index];
            over(who, *rate, wait)
        })
    }

    // Takes a request from every bucket, or from none: the error names the
    // first bucket that is empty and the milliseconds until it holds one.
    fn take(&self, keys: &[(Key, u32)], now: Instant) -> Result<(), (usize, u64)> {
        let mut buckets = capsid_host::lock(&self.0);
        for (index, (key, per_minute)) in keys.iter().enumerate() {
            let per_minute = u64::from(*per_minute);
            let capacity = per_minute.saturating_mul(REQUEST);
            let bucket = buckets.entry(*key).or_insert(Bucket {
                held: capacity,
                at: now,
            });
            let elapsed =
                u64::try_from(now.duration_since(bucket.at).as_millis()).unwrap_or(u64::MAX);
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
}

fn over(who: &str, rate: u32, wait_ms: u64) -> Error {
    Error::quota(format!(
        "{who} is over its rate of {rate} requests a minute; retry in {} s",
        wait_ms.div_ceil(1000)
    ))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn test_a_bucket_holds_a_minute_of_requests_and_refills_over_it() {
        let rates = Rates::default();
        let key = Key::Project(ProjectId::new());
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
        let other = Key::Token(TokenId::new());
        assert!(rates.take(&[(other, 1)], start).is_ok());
        assert_eq!(rates.take(&[(other, 1)], start), Err((0, 60_000)));
    }

    #[test]
    fn test_a_request_takes_from_every_level_or_from_none() {
        let rates = Rates::default();
        let (parent, child) = (
            Key::Project(ProjectId::new()),
            Key::Project(ProjectId::new()),
        );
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
