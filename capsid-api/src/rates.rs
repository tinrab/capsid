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
    // Takes one request from the caller's project and token buckets. Root,
    // which has no subject, and a caller across every project have no rate.
    pub(crate) fn admit(&self, caller: &Caller) -> Result<()> {
        let (Some(_), Some(project), Some(terms)) =
            (&caller.subject, &caller.project, &caller.terms)
        else {
            return Ok(());
        };

        let now = Instant::now();
        if let Some(rate) = terms.requests_per_minute() {
            self.take(Key::Project(project.id), rate, now)
                .map_err(|wait| over(&format!("project {}", project.name), rate, wait))?;
        }

        if let (Some(rate), Principal::Token { id, name }) =
            (terms.token_requests_per_minute(), &caller.principal)
        {
            self.take(Key::Token(*id), rate, now)
                .map_err(|wait| over(&format!("token {name}"), rate, wait))?;
        }
        Ok(())
    }

    // Takes a request, or says how many milliseconds until one is free.
    fn take(&self, key: Key, per_minute: u32, now: Instant) -> Result<(), u64> {
        let per_minute = u64::from(per_minute);
        let capacity = per_minute.saturating_mul(REQUEST);
        let mut buckets = capsid_host::lock(&self.0);
        let bucket = buckets.entry(key).or_insert(Bucket {
            held: capacity,
            at: now,
        });
        let elapsed = u64::try_from(now.duration_since(bucket.at).as_millis()).unwrap_or(u64::MAX);
        let refilled = elapsed.saturating_mul(per_minute).saturating_mul(REQUEST) / MINUTE_MS;
        bucket.held = bucket.held.saturating_add(refilled).min(capacity);
        bucket.at = now;
        if bucket.held >= REQUEST {
            bucket.held -= REQUEST;
            return Ok(());
        }

        let missing = REQUEST - bucket.held;
        Err(missing.saturating_mul(MINUTE_MS).div_ceil(capacity.max(1)))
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
            assert!(rates.take(key, 60, start).is_ok());
        }
        assert_eq!(rates.take(key, 60, start), Err(1000));
        assert!(rates.take(key, 60, start + Duration::from_secs(1)).is_ok());
        assert!(rates.take(key, 60, start + Duration::from_secs(1)).is_err());
        let other = Key::Token(TokenId::new());
        assert!(rates.take(other, 1, start).is_ok());
        assert_eq!(rates.take(other, 1, start), Err(60_000));
    }
}
