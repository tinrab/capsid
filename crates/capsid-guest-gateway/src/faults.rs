use std::{
    collections::BTreeMap,
    future,
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_core::sync::lock;
use capsid_model::{
    FaultId,
    fault::{CallEffect, CallFault, Party},
    time::UnixMillis,
};
use tokio::sync::watch;

// The faults of the calls that this worker carries, from its routes, and how
// often each took effect here.
#[derive(Clone, Default)]
pub struct CallFaults(Arc<Shared>);

#[derive(Default)]
struct Shared {
    faults: watch::Sender<Vec<CallFault>>,

    tallies: Mutex<BTreeMap<FaultId, Tally>>,
}

#[derive(Default)]
struct Tally {
    // Those that were done while the fault loses the answers of some.
    writes: u64,

    effects: u64,

    reported: u64,
}

impl CallFaults {
    pub fn replace(&self, faults: Vec<CallFault>) {
        lock(&self.0.tallies).retain(|id, tally| {
            tally.effects > tally.reported || faults.iter().any(|fault| fault.fault == *id)
        });
        self.0.faults.send_replace(faults);
    }

    // Whether a partition is between them now.
    pub fn cuts(&self, caller: Party, called: Party) -> bool {
        let cut = self.find(caller, called, |effect| {
            matches!(effect, CallEffect::Cut).then_some(())
        });
        cut.is_some_and(|(fault, ())| {
            self.took_effect(fault);
            true
        })
    }

    // Ends once a partition is between them.
    pub async fn cut(&self, caller: Party, called: Party) {
        let mut faults = self.0.faults.subscribe();
        while !self.cuts(caller, called) {
            if faults.changed().await.is_err() {
                return future::pending().await;
            }
        }
    }

    // How long a delay between them holds this piece of a call.
    pub fn hold(&self, caller: Party, called: Party) -> Duration {
        let held = self.find(caller, called, |effect| match effect {
            CallEffect::Hold { ms } => Some(ms),
            _ => None,
        });
        held.map_or(Duration::ZERO, |(fault, ms)| {
            self.took_effect(fault);
            Duration::from_millis(ms.into())
        })
    }

    // Whether the caller doesn't hear of this write, which was done.
    pub(crate) fn loses_answer(&self, caller: Party, called: Party) -> bool {
        let losing = self.find(caller, called, |effect| match effect {
            CallEffect::LoseAnswer { one_in } => Some(one_in),
            _ => None,
        });
        let Some((fault, one_in)) = losing else {
            return false;
        };
        let mut tallies = lock(&self.0.tallies);
        let tally = tallies.entry(fault).or_default();
        tally.writes += 1;
        let lost = tally.writes.is_multiple_of(one_in.into());
        tally.effects += u64::from(lost);
        lost
    }

    // What the leader hasn't heard of yet.
    pub fn report(&self) -> BTreeMap<FaultId, u64> {
        lock(&self.0.tallies)
            .iter()
            .filter(|(_, tally)| tally.effects > tally.reported)
            .map(|(fault, tally)| (*fault, tally.effects))
            .collect()
    }

    pub fn reported(&self, effects: &BTreeMap<FaultId, u64>) {
        let mut tallies = lock(&self.0.tallies);
        for (fault, count) in effects {
            if let Some(tally) = tallies.get_mut(fault) {
                tally.reported = *count;
            }
        }
    }

    // The oldest fault between them that has the effect.
    fn find<T>(
        &self,
        caller: Party,
        called: Party,
        effect: impl Fn(CallEffect) -> Option<T>,
    ) -> Option<(FaultId, T)> {
        let now = UnixMillis::now();
        self.0
            .faults
            .borrow()
            .iter()
            .filter(|fault| fault.covers(caller, called, now))
            .find_map(|fault| Some((fault.fault, effect(fault.effect)?)))
    }

    fn took_effect(&self, fault: FaultId) {
        lock(&self.0.tallies).entry(fault).or_default().effects += 1;
    }
}
