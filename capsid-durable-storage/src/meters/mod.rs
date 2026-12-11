use std::{
    collections::BTreeMap,
    mem,
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_core::sync::lock;
use capsid_model::{
    DurableClassId,
    durable::{ClassTimes, KeySize, MAX_REPORTED, ShardReport, ShardUse},
    metrics::Times,
    time::UnixMillis,
};

use crate::{KeyName, ShardKey};

#[derive(Debug, Clone, Copy, Default)]
struct Tally {
    requests: u64,

    commits: u64,
}

#[derive(Default)]
struct Inner {
    shards: BTreeMap<ShardKey, Tally>,

    times: BTreeMap<DurableClassId, Times>,

    // What the database of each key whose sandbox runs here holds, by the
    // key's generation, until reported.
    keys: BTreeMap<KeyName, (u64, u64)>,

    // The report the controller has not taken yet.
    pending: Option<ShardReport>,

    // Starts at the clock, so a restarted worker never reuses a sequence
    // number it already sent.
    next: u64,
}

// What the worker counted for durable shards since its last report: the
// requests its sandboxes took, the commits it made durable and how long they
// took, and the sizes of its sandboxes' databases.
#[derive(Clone)]
pub(crate) struct Meters(Arc<Mutex<Inner>>);

impl Default for Meters {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(Inner {
            next: UnixMillis::now().as_ms(),
            ..Inner::default()
        })))
    }
}

impl Meters {
    pub(crate) fn request(&self, class: DurableClassId, shard: u16) {
        let mut inner = lock(&self.0);
        let tally = inner.shards.entry((class, shard)).or_default();
        tally.requests = tally.requests.saturating_add(1);
    }

    pub(crate) fn commit(&self, class: DurableClassId, shard: u16, took: Duration) {
        let mut inner = lock(&self.0);
        let tally = inner.shards.entry((class, shard)).or_default();
        tally.commits = tally.commits.saturating_add(1);
        inner.times.entry(class).or_default().observe(took);
    }

    pub(crate) fn key_size(&self, class: DurableClassId, key: &str, generation: u64, bytes: u64) {
        lock(&self.0)
            .keys
            .insert((class, key.to_owned()), (generation, bytes));
    }

    // The report to send: the one not taken yet, or a new one of what was
    // counted since and the sizes of the shards this worker keeps first, for
    // at most `MAX_REPORTED` entries of each kind; none when there is
    // nothing to say.
    pub(crate) fn report(&self, stored: Vec<(ShardKey, u64)>) -> Option<ShardReport> {
        let mut inner = lock(&self.0);
        if let Some(pending) = &inner.pending {
            return Some(pending.clone());
        }

        let mut uses: BTreeMap<ShardKey, ShardUse> = take_first(&mut inner.shards)
            .iter()
            .map(|((class, shard), tally)| {
                (
                    (*class, *shard),
                    ShardUse {
                        class: *class,
                        shard: *shard,
                        requests: tally.requests,
                        commits: tally.commits,
                        stored_bytes: None,
                    },
                )
            })
            .collect();
        for ((class, shard), bytes) in stored {
            if uses.len() >= MAX_REPORTED && !uses.contains_key(&(class, shard)) {
                continue;
            }

            uses.entry((class, shard))
                .or_insert_with(|| ShardUse {
                    class,
                    shard,
                    requests: 0,
                    commits: 0,
                    stored_bytes: None,
                })
                .stored_bytes = Some(bytes);
        }

        let commit_times = take_first(&mut inner.times)
            .into_iter()
            .map(|(class, times)| ClassTimes { class, times })
            .collect();
        let keys = take_first(&mut inner.keys)
            .into_iter()
            .map(|((class, key), (generation, bytes))| KeySize {
                class,
                key,
                generation,
                bytes,
            })
            .collect();
        let report = ShardReport {
            sequence: inner.next,
            shards: uses.into_values().collect(),
            commit_times,
            keys,
        };
        if report.shards.is_empty() && report.commit_times.is_empty() && report.keys.is_empty() {
            return None;
        }

        inner.next += 1;
        inner.pending = Some(report.clone());
        Some(report)
    }

    pub(crate) fn taken(&self, sequence: u64) {
        let mut inner = lock(&self.0);
        if inner
            .pending
            .as_ref()
            .is_some_and(|report| report.sequence == sequence)
        {
            inner.pending = None;
        }
    }
}

// Takes the first `MAX_REPORTED` entries, leaving the rest for later.
fn take_first<K: Ord + Clone, V>(map: &mut BTreeMap<K, V>) -> BTreeMap<K, V> {
    let rest = match map.keys().nth(MAX_REPORTED).cloned() {
        Some(first) => map.split_off(&first),
        None => BTreeMap::new(),
    };
    mem::replace(map, rest)
}

#[cfg(test)]
mod tests;
