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
    script::{MAX_METERED_SCRIPTS, MeterReport, ScriptMeter},
    time::UnixMillis,
};

#[derive(Debug, Clone, Copy, Default)]
struct Tally {
    invocations: u64,

    cpu_ms: u64,
}

// What the host's invocations used per script since its last report.
pub(crate) struct Meters {
    tallies: Mutex<BTreeMap<String, Tally>>,

    // The report the controller has not taken yet.
    pending: Mutex<Option<MeterReport>>,

    // Starts at the clock, so a restarted host never reuses a sequence number
    // its attempt already sent.
    next: AtomicU64,
}

impl Meters {
    pub(crate) fn new() -> Self {
        Self {
            tallies: Mutex::new(BTreeMap::new()),
            pending: Mutex::new(None),
            next: AtomicU64::new(UnixMillis::now().as_ms()),
        }
    }

    pub(crate) fn count(&self, script: &str, cpu_ms: u64) {
        let mut tallies = lock(&self.tallies);
        let tally = tallies.entry(script.to_owned()).or_default();
        tally.invocations = tally.invocations.saturating_add(1);
        tally.cpu_ms = tally.cpu_ms.saturating_add(cpu_ms);
    }

    // The report to send: the one not taken yet, or a new one of what was
    // counted since, for at most the scripts one report covers.
    pub(crate) fn report(&self) -> Option<MeterReport> {
        let mut pending = lock(&self.pending);
        if pending.is_none() {
            let tallies = {
                let mut tallies = lock(&self.tallies);
                let rest = match tallies.keys().nth(MAX_METERED_SCRIPTS).cloned() {
                    Some(first) => tallies.split_off(&first),
                    None => BTreeMap::new(),
                };
                mem::replace(&mut *tallies, rest)
            };
            if tallies.is_empty() {
                return None;
            }

            *pending = Some(MeterReport {
                sequence: self.next.fetch_add(1, Ordering::Relaxed),
                scripts: tallies
                    .into_iter()
                    .filter_map(|(script, tally)| {
                        Some(ScriptMeter {
                            script: script.parse().ok()?,
                            invocations: tally.invocations,
                            cpu_ms: tally.cpu_ms,
                        })
                    })
                    .collect(),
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

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_report_is_sent_again_until_taken() -> Result {
        let meters = Meters::new();
        assert!(meters.report().is_none());
        meters.count("hello", 3);
        meters.count("hello", 4);
        let report = meters.report().ok_or("nothing to report")?;
        assert_eq!(report.scripts.len(), 1);
        assert_eq!(
            (report.scripts[0].invocations, report.scripts[0].cpu_ms),
            (2, 7)
        );
        meters.count("hello", 1);
        assert_eq!(meters.report().as_ref(), Some(&report));
        meters.taken(report.sequence);
        let next = meters.report().ok_or("nothing to report")?;
        assert!(next.sequence > report.sequence);
        assert_eq!(next.scripts[0].invocations, 1);
        Ok(())
    }
}
