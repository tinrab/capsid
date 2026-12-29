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
};
use capsid_quorum::Pending;

use crate::{KeyName, ShardKey};

#[derive(Debug, Clone, Copy, Default)]
struct Tally {
    requests: u64,

    commits: u64,
}

// What the database of a key holds, at the key's generation.
#[derive(Debug, Clone, Copy)]
struct Size {
    generation: u64,

    bytes: u64,
}

#[derive(Default)]
struct Inner {
    shards: BTreeMap<ShardKey, Tally>,

    times: BTreeMap<DurableClassId, Times>,

    // Those of the keys whose sandboxes run here, until reported.
    keys: BTreeMap<KeyName, Size>,

    reports: Pending<ShardReport>,
}

// What the worker counted for durable shards since its last report: the
// requests its sandboxes took, the commits it made durable and how long they
// took, and the sizes of its sandboxes' databases.
#[derive(Clone, Default)]
pub(crate) struct Meters(Arc<Mutex<Inner>>);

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
            .insert((class, key.to_owned()), Size { generation, bytes });
    }

    // The report to send: the one not taken yet, or a new one of what was
    // counted since and the sizes of the shards this worker keeps first, for
    // at most `MAX_REPORTED` entries of each kind; none when there is
    // nothing to say.
    pub(crate) fn report(&self, stored: Vec<(ShardKey, u64)>) -> Option<ShardReport> {
        let mut inner = lock(&self.0);
        let Inner {
            shards,
            times,
            keys,
            reports,
        } = &mut *inner;
        reports.next(|sequence| {
            let report = ShardReport {
                sequence,
                shards: uses(take_first(shards), stored),
                commit_times: take_first(times)
                    .into_iter()
                    .map(|(class, times)| ClassTimes { class, times })
                    .collect(),
                keys: take_first(keys)
                    .into_iter()
                    .map(|((class, key), size)| KeySize {
                        class,
                        key,
                        generation: size.generation,
                        bytes: size.bytes,
                    })
                    .collect(),
            };
            let empty = report.shards.is_empty()
                && report.commit_times.is_empty()
                && report.keys.is_empty();
            (!empty).then_some(report)
        })
    }

    pub(crate) fn taken(&self, sequence: u64) {
        lock(&self.0).reports.taken(sequence);
    }
}

// What each shard counted, with the sizes of those `stored` names, for at most
// `MAX_REPORTED` shards.
fn uses(counted: BTreeMap<ShardKey, Tally>, stored: Vec<(ShardKey, u64)>) -> Vec<ShardUse> {
    let used = |(class, shard): ShardKey, tally: Tally| ShardUse {
        class,
        shard,
        requests: tally.requests,
        commits: tally.commits,
        stored_bytes: None,
    };
    let mut uses: BTreeMap<ShardKey, ShardUse> = counted
        .into_iter()
        .map(|(key, tally)| (key, used(key, tally)))
        .collect();
    for (key, bytes) in stored {
        if uses.len() >= MAX_REPORTED && !uses.contains_key(&key) {
            continue;
        }

        uses.entry(key)
            .or_insert_with(|| used(key, Tally::default()))
            .stored_bytes = Some(bytes);
    }
    uses.into_values().collect()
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
