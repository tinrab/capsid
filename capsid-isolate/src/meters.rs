use std::{
    collections::BTreeMap,
    mem,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use capsid_core::sync::lock;
use capsid_model::{
    durable::MAX_REPORTED,
    script::{
        MAX_METERED_SCRIPTS, MAX_REPORTED_RESETS, MeterReport, ObjectMeter, ObjectReset,
        ScriptMeter, ShardSockets,
    },
    time::UnixMillis,
};
use capsid_protocol::DurableClassId;

#[derive(Debug, Clone, Copy, Default)]
struct Tally {
    invocations: u64,

    cpu_ms: u64,
}

type ShardKey = (DurableClassId, u16);

// What the host's invocations used per script, and what reached the objects
// of each shard it owns, since its last report.
#[derive(Default)]
struct Counts {
    scripts: BTreeMap<String, Tally>,

    objects: BTreeMap<ShardKey, ObjectMeter>,

    resets: Vec<ObjectReset>,

    // The sockets per shard as the last report said them.
    sockets: BTreeMap<ShardKey, u64>,
}

pub(crate) struct Meters {
    counts: Mutex<Counts>,

    // The report the controller has not taken yet.
    pending: Mutex<Option<MeterReport>>,

    // Starts at the clock, so a restarted host never reuses a sequence number
    // its attempt already sent.
    next: AtomicU64,
}

impl Meters {
    pub(crate) fn new() -> Self {
        Self {
            counts: Mutex::default(),
            pending: Mutex::new(None),
            next: AtomicU64::new(UnixMillis::now().as_ms()),
        }
    }

    pub(crate) fn count(&self, script: &str, cpu_ms: u64) {
        let mut counts = lock(&self.counts);
        let tally = counts.scripts.entry(script.to_owned()).or_default();
        tally.invocations = tally.invocations.saturating_add(1);
        tally.cpu_ms = tally.cpu_ms.saturating_add(cpu_ms);
    }

    fn object(&self, class: DurableClassId, shard: u16, count: impl FnOnce(&mut ObjectMeter)) {
        let mut counts = lock(&self.counts);
        let meter = counts
            .objects
            .entry((class, shard))
            .or_insert_with(|| ObjectMeter {
                class,
                shard,
                requests: 0,
                resets: 0,
                alarms: 0,
                failed_alarms: 0,
            });
        count(meter);
    }

    // An event that reached an object: a request, an alarm run, or a socket
    // message.
    pub(crate) fn request(&self, class: DurableClassId, shard: u16) {
        self.object(class, shard, |meter| meter.requests += 1);
    }

    pub(crate) fn alarm(&self, class: DurableClassId, shard: u16, succeeded: bool) {
        self.object(class, shard, |meter| {
            meter.alarms += 1;
            if !succeeded {
                meter.failed_alarms += 1;
            }
        });
    }

    // An object was reset; the first ones since the last report are named,
    // and every one is counted.
    pub(crate) fn reset(&self, class: DurableClassId, shard: u16, key: &str, reason: &str) {
        self.object(class, shard, |meter| meter.resets += 1);
        let mut counts = lock(&self.counts);
        if counts.resets.len() < MAX_REPORTED_RESETS {
            counts.resets.push(ObjectReset {
                class,
                key: key.to_owned(),
                reason: reason.to_owned(),
                at: UnixMillis::now(),
            });
        }
    }

    // The report to send: the one not taken yet, or a new one of what was
    // counted since, for at most the scripts and shards one report covers,
    // with the shards whose sockets changed from `sockets`, which the host
    // holds now.
    pub(crate) fn report(&self, sockets: BTreeMap<ShardKey, u64>) -> Option<MeterReport> {
        let mut pending = lock(&self.pending);
        if pending.is_none() {
            let mut counts = lock(&self.counts);
            let scripts = take_first(&mut counts.scripts, MAX_METERED_SCRIPTS);
            let objects = take_first(&mut counts.objects, MAX_REPORTED);
            let resets = mem::take(&mut counts.resets);
            let mut changed: Vec<ShardSockets> = counts
                .sockets
                .keys()
                .filter(|key| !sockets.contains_key(key))
                .map(|(class, shard)| ShardSockets {
                    class: *class,
                    shard: *shard,
                    open: 0,
                })
                .collect();
            changed.extend(
                sockets
                    .iter()
                    .filter(|(key, open)| counts.sockets.get(key) != Some(open))
                    .map(|((class, shard), open)| ShardSockets {
                        class: *class,
                        shard: *shard,
                        open: *open,
                    }),
            );
            changed.truncate(MAX_REPORTED);
            if scripts.is_empty() && objects.is_empty() && resets.is_empty() && changed.is_empty() {
                return None;
            }

            // A shard past the limit still differs from the last report, so
            // the next one names it.
            for shard in &changed {
                let key = (shard.class, shard.shard);
                if shard.open == 0 {
                    counts.sockets.remove(&key);
                } else {
                    counts.sockets.insert(key, shard.open);
                }
            }

            *pending = Some(MeterReport {
                sequence: self.next.fetch_add(1, Ordering::Relaxed),
                scripts: scripts
                    .into_iter()
                    .filter_map(|(script, tally)| {
                        Some(ScriptMeter {
                            script: script.parse().ok()?,
                            invocations: tally.invocations,
                            cpu_ms: tally.cpu_ms,
                        })
                    })
                    .collect(),
                objects: objects.into_values().collect(),
                sockets: changed,
                resets,
            });
        }
        pending.clone()
    }

    pub(crate) fn taken(&self, sequence: u64) {
        let mut pending = lock(&self.pending);
        if pending
            .as_ref()
            .is_some_and(|report| report.sequence == sequence)
        {
            *pending = None;
        }
    }
}

// Takes the first `count` entries, leaving the rest for the next report.
fn take_first<K: Ord + Clone, V>(map: &mut BTreeMap<K, V>, count: usize) -> BTreeMap<K, V> {
    let rest = match map.keys().nth(count).cloned() {
        Some(first) => map.split_off(&first),
        None => BTreeMap::new(),
    };
    mem::replace(map, rest)
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_report_is_sent_again_until_taken() -> Result {
        let meters = Meters::new();
        assert!(meters.report(BTreeMap::new()).is_none());
        meters.count("hello", 3);
        meters.count("hello", 4);
        let report = meters.report(BTreeMap::new()).ok_or("nothing to report")?;
        assert_eq!(report.scripts.len(), 1);
        assert_eq!(
            (report.scripts[0].invocations, report.scripts[0].cpu_ms),
            (2, 7)
        );
        meters.count("hello", 1);
        assert_eq!(meters.report(BTreeMap::new()).as_ref(), Some(&report));
        meters.taken(report.sequence);
        let next = meters.report(BTreeMap::new()).ok_or("nothing to report")?;
        assert!(next.sequence > report.sequence);
        assert_eq!(next.scripts[0].invocations, 1);
        Ok(())
    }

    #[test]
    fn test_objects_are_counted_by_shard_and_sockets_reported_when_they_change() -> Result {
        let meters = Meters::new();
        let class = DurableClassId::new();
        meters.request(class, 2);
        meters.request(class, 2);
        meters.alarm(class, 2, false);
        meters.reset(class, 2, "room", "its storage failed");
        let sockets = BTreeMap::from([((class, 2), 3)]);
        let report = meters.report(sockets.clone()).ok_or("nothing to report")?;
        let meter = &report.objects[0];
        assert_eq!(
            (
                meter.requests,
                meter.alarms,
                meter.failed_alarms,
                meter.resets
            ),
            (2, 1, 1, 1)
        );
        assert_eq!(report.resets[0].key, "room");
        assert_eq!(report.sockets[0].open, 3);
        meters.taken(report.sequence);

        // The same sockets say nothing new; when they close, the shard
        // reports none.
        assert!(meters.report(sockets).is_none());
        let closed = meters.report(BTreeMap::new()).ok_or("nothing to report")?;
        assert_eq!(closed.sockets.len(), 1);
        assert_eq!(closed.sockets[0].open, 0);
        Ok(())
    }

    #[test]
    fn test_the_sockets_of_shards_past_the_limit_are_in_the_next_report() -> Result {
        let meters = Meters::new();
        let class = DurableClassId::new();
        let shards = u16::try_from(MAX_REPORTED + 1)?;
        let sockets: BTreeMap<_, _> = (0..shards).map(|shard| ((class, shard), 1)).collect();
        let first = meters.report(sockets.clone()).ok_or("nothing to report")?;
        assert_eq!(first.sockets.len(), MAX_REPORTED);
        meters.taken(first.sequence);
        let second = meters.report(sockets.clone()).ok_or("nothing to report")?;
        assert_eq!(second.sockets.len(), 1);
        meters.taken(second.sequence);
        assert!(meters.report(sockets).is_none());
        Ok(())
    }
}
