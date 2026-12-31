// What the leader said of the objects that guests read here, for a program that
// reads a file in many ranges. Only a read that names the object's ETag is
// answered from it: any other may have to see a newer object.

use std::{collections::BTreeMap, sync::Mutex, time::Duration};

use capsid_core::sync::lock;
use capsid_model::{AttemptId, Name, bucket::Conditions};
use tokio::time::Instant;

use crate::ReadableObject;

// With the time that a transfer keeps its voucher, less than the voucher lasts.
const GRANT_TTL: Duration = Duration::from_mins(10);

// Those of all guests; the oldest go first.
const MAX_GRANTS: usize = 4_096;

// Who read which object.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Asked {
    pub(crate) attempt: AttemptId,

    pub(crate) script: Option<String>,

    pub(crate) bucket: Name,

    pub(crate) key: String,
}

struct Grant {
    readable: ReadableObject,

    at: Instant,
}

#[derive(Default)]
pub(crate) struct Grants(Mutex<BTreeMap<Asked, Grant>>);

impl Grants {
    // What is known of the object with the ETag that `conditions` name.
    pub(crate) fn get(&self, asked: &Asked, conditions: &Conditions) -> Option<ReadableObject> {
        let digest = conditions.if_match.as_ref()?;
        lock(&self.0)
            .get(asked)
            .filter(|grant| grant.at.elapsed() < GRANT_TTL)
            .filter(|grant| grant.readable.object.digest == *digest)
            .map(|grant| grant.readable.clone())
    }

    pub(crate) fn keep(&self, asked: Asked, readable: ReadableObject) {
        let mut grants = lock(&self.0);
        if grants.len() >= MAX_GRANTS {
            grants.retain(|_, grant| grant.at.elapsed() < GRANT_TTL);
        }

        if grants.len() >= MAX_GRANTS
            && let Some(oldest) = grants
                .iter()
                .min_by_key(|(_, grant)| grant.at)
                .map(|(asked, _)| asked.clone())
        {
            grants.remove(&oldest);
        }

        let at = Instant::now();
        grants.insert(asked, Grant { readable, at });
    }

    pub(crate) fn forget(&self, asked: &Asked) {
        lock(&self.0).remove(asked);
    }
}
