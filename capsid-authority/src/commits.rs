use std::{
    collections::HashMap,
    mem,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use capsid_core::sync;
use capsid_model::{FunctionId, InstanceId, LedgerId, NodeId, WorkloadId};
use tokio::sync::watch;

use crate::{load::Loads, work::Changed};

pub const MAX_READ_WAIT: Duration = Duration::from_secs(30);

// How long after a controller starts to lead its workers may take to connect
// to it: a few of their polls.
const RETURN_TIME: Duration = Duration::from_secs(10);

#[derive(Debug)]
pub struct Commits {
    any: watch::Sender<u64>,

    ledgers: Mutex<HashMap<LedgerId, watch::Sender<u64>>>,

    secrets: watch::Sender<u64>,

    changes: watch::Sender<u64>,

    workers: Mutex<HashMap<NodeId, Worker>>,

    workloads: Mutex<Changed<WorkloadId>>,

    functions: Mutex<Changed<FunctionId>>,

    calls: Mutex<HashMap<FunctionId, watch::Sender<u64>>>,

    room: AtomicBool,

    led_since: Mutex<Option<Instant>>,

    routes: watch::Sender<u64>,

    loads: Loads,
}

#[derive(Debug)]
struct Worker {
    work: Changed<InstanceId>,
    changed: watch::Sender<u64>,
}

impl Default for Worker {
    // What changed before anyone looked is unknown.
    fn default() -> Self {
        Self {
            work: Changed::All,
            changed: watch::Sender::new(0),
        }
    }
}

impl Default for Commits {
    fn default() -> Self {
        Self {
            any: watch::Sender::new(0),
            ledgers: Mutex::default(),
            secrets: watch::Sender::new(0),
            changes: watch::Sender::new(0),
            workers: Mutex::default(),
            workloads: Mutex::new(Changed::All),
            functions: Mutex::new(Changed::All),
            calls: Mutex::default(),
            room: AtomicBool::new(true),
            led_since: Mutex::default(),
            routes: watch::Sender::new(0),
            loads: Loads::default(),
        }
    }
}

impl Commits {
    pub fn committed(&self, ledger: LedgerId) {
        self.any.send_modify(bump);
        if let Some(sender) = sync::lock(&self.ledgers).get(&ledger) {
            sender.send_modify(bump);
        }
    }

    pub fn ledger(&self, ledger: LedgerId) -> watch::Receiver<u64> {
        sync::lock(&self.ledgers)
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

    // Wakes when a commit changes what a worker should do.
    pub fn worker(&self, node: NodeId) -> watch::Receiver<u64> {
        sync::lock(&self.workers)
            .entry(node)
            .or_default()
            .changed
            .subscribe()
    }

    // Takes the changes that the caller now looks at for commands.
    pub fn take_work(&self, node: NodeId) -> Changed<InstanceId> {
        mem::take(&mut sync::lock(&self.workers).entry(node).or_default().work)
    }

    // Puts back the changes that still need a look.
    pub fn return_work(&self, node: NodeId, work: Changed<InstanceId>) {
        sync::lock(&self.workers)
            .entry(node)
            .or_default()
            .work
            .merge(work);
    }

    pub(crate) fn instance_changed(&self, node: NodeId, instance: InstanceId) {
        let mut workers = sync::lock(&self.workers);
        let worker = workers.entry(node).or_default();
        worker.work.add(instance);
        worker.changed.send_modify(bump);
    }

    pub(crate) fn worker_changed(&self, node: NodeId) {
        sync::lock(&self.workers)
            .entry(node)
            .or_default()
            .changed
            .send_modify(bump);
    }

    // A controller that starts to lead has missed the commits of the last
    // leader, so it looks at everything once.
    pub fn lead(&self) {
        *sync::lock(&self.led_since) = Some(Instant::now());
        self.loads.clear();
        self.forget();
    }

    pub(crate) fn forget(&self) {
        self.workloads_changed(Changed::All);
        self.functions_changed(Changed::All);
        for worker in sync::lock(&self.workers).values_mut() {
            worker.work = Changed::All;
            worker.changed.send_modify(bump);
        }
    }

    // Whether workers may still be on their way to this leader. Their sessions
    // end with the last one, so until then they look offline.
    pub fn workers_returning(&self) -> bool {
        sync::lock(&self.led_since).is_some_and(|since| since.elapsed() < RETURN_TIME)
    }

    pub fn led_since(&self) -> Option<Instant> {
        *sync::lock(&self.led_since)
    }

    // Takes the workloads that the control loop now looks at.
    pub fn take_workloads(&self) -> Changed<WorkloadId> {
        mem::take(&mut sync::lock(&self.workloads))
    }

    pub fn workloads_changed(&self, changed: Changed<WorkloadId>) {
        sync::lock(&self.workloads).merge(changed);
    }

    pub fn take_functions(&self) -> Changed<FunctionId> {
        mem::take(&mut sync::lock(&self.functions))
    }

    pub(crate) fn functions_changed(&self, changed: Changed<FunctionId>) {
        {
            let calls = sync::lock(&self.calls);
            for (function, sender) in &*calls {
                if changed.contains(function) {
                    sender.send_modify(bump);
                }
            }
        }

        sync::lock(&self.functions).merge(changed);
    }

    // Wakes when a commit changes the calls or sandboxes of a function.
    pub fn calls(&self, function: FunctionId) -> watch::Receiver<u64> {
        let mut calls = sync::lock(&self.calls);
        calls.retain(|_, sender| sender.receiver_count() > 0);
        calls
            .entry(function)
            .or_insert_with(|| watch::Sender::new(0))
            .subscribe()
    }

    // Whether an instance ended since the last call, or a worker opened, so that
    // work waiting for room may fit.
    pub fn take_room(&self) -> bool {
        self.room.swap(false, Ordering::AcqRel)
    }

    pub(crate) fn room_made(&self) {
        self.room.store(true, Ordering::Release);
    }

    pub fn loads(&self) -> &Loads {
        &self.loads
    }

    pub(crate) fn routes_changed(&self) {
        self.routes.send_modify(bump);
    }

    // Wakes when a commit may change a route to a service.
    pub fn routes(&self) -> watch::Receiver<u64> {
        self.routes.subscribe()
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
