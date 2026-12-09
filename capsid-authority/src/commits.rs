use std::{collections::HashMap, sync::Mutex, time::Duration};

use capsid_model::LedgerId;
use tokio::sync::watch;

pub const MAX_READ_WAIT: Duration = Duration::from_secs(30);

#[derive(Debug)]
pub struct Commits {
    any: watch::Sender<u64>,

    ledgers: Mutex<HashMap<LedgerId, watch::Sender<u64>>>,

    secrets: watch::Sender<u64>,

    changes: watch::Sender<u64>,
}

impl Default for Commits {
    fn default() -> Self {
        Self {
            any: watch::Sender::new(0),
            ledgers: Mutex::default(),
            secrets: watch::Sender::new(0),
            changes: watch::Sender::new(0),
        }
    }
}

impl Commits {
    pub fn committed(&self, ledger: LedgerId) {
        self.any.send_modify(bump);
        if let Some(sender) = capsid_core::sync::lock(&self.ledgers).get(&ledger) {
            sender.send_modify(bump);
        }
    }

    pub fn ledger(&self, ledger: LedgerId) -> watch::Receiver<u64> {
        capsid_core::sync::lock(&self.ledgers)
            .entry(ledger)
            .or_insert_with(|| watch::Sender::new(0))
            .subscribe()
    }

    pub fn any(&self) -> watch::Receiver<u64> {
        self.any.subscribe()
    }

    pub fn secret_changed(&self) {
        self.secrets.send_modify(bump);
    }

    // Wakes on each commit that stores a secret revision.
    pub fn secrets(&self) -> watch::Receiver<u64> {
        self.secrets.subscribe()
    }

    pub fn changed(&self) {
        self.changes.send_modify(bump);
    }

    // Wakes on each commit that changed anything, which is when new events
    // can be read.
    pub fn changes(&self) -> watch::Receiver<u64> {
        self.changes.subscribe()
    }
}

fn bump(count: &mut u64) {
    *count = count.wrapping_add(1);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_commit_wakes_its_ledger_and_the_shared_watch_only() {
        let commits = Commits::default();
        let first = LedgerId::new();
        let mut any = commits.any();
        let mut watched = commits.ledger(first);
        let mut other = commits.ledger(LedgerId::new());
        commits.committed(first);
        assert!(any.has_changed().unwrap_or(false));
        assert!(watched.has_changed().unwrap_or(false));
        assert!(!other.has_changed().unwrap_or(true));
        assert_eq!(*watched.borrow_and_update(), 1);
        assert_eq!(*any.borrow_and_update(), 1);
        assert_eq!(*other.borrow_and_update(), 0);
    }
}
