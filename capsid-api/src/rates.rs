use std::time::Instant;

use capsid_core::{
    rates::{Buckets, Empty},
    units::SECOND_MS,
};
use capsid_error::{Error, Result};
use capsid_model::{ProjectId, TokenId, access::Principal, profile::RequestRate};

use crate::tokens::Caller;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Key {
    Project(ProjectId),

    Token(TokenId),
}

// Token buckets for the request rates in project quotas. Each daemon keeps
// its own, so a client that spreads its requests over several controllers
// gets each one's rate.
#[derive(Default)]
pub(crate) struct Rates(Buckets<Key>);

impl Rates {
    // Takes one request from the bucket of every level on the caller's path
    // that sets a rate, and from its token's bucket. Root, which has no
    // subject, and a caller across every project have no rate.
    pub(crate) fn admit(&self, caller: &Caller) -> Result<()> {
        let (Some(_), Some(terms)) = (&caller.subject, &caller.terms) else {
            return Ok(());
        };

        let mut wanted: Vec<(Key, u32, String)> = terms
            .rates(RequestRate::Project)
            .map(|(index, rate)| {
                let level = &terms.levels[index];
                (Key::Project(level.project), rate, level.label())
            })
            .collect();
        if let Principal::Token { id, name } = &caller.principal
            && let Some(rate) = terms.lowest_rate(RequestRate::Token)
        {
            wanted.push((Key::Token(*id), rate, format!("token {name}")));
        }

        let keys: Vec<(Key, u32)> = wanted.iter().map(|(key, rate, _)| (*key, *rate)).collect();
        self.0
            .take(&keys, Instant::now())
            .map_err(|Empty { index, wait_ms }| {
                let (_, rate, who) = &wanted[index];
                over(who, *rate, wait_ms)
            })
    }
}

fn over(who: &str, rate: u32, wait_ms: u64) -> Error {
    Error::quota_exceeded(format!(
        "{who} is over its rate of {rate} requests a minute; retry in {} s",
        wait_ms.div_ceil(SECOND_MS)
    ))
}
