use capsid_core::{testing::Result, units::MINUTE_MS};
use capsid_model::{Instance, RequestId, SleepReason, time::UnixMillis, workload::Spec};

use crate::{
    controller::{failure::WorkerPresence, leaving::LeavingWorker},
    testing::{self, new_instance, node, sleepers, small_spec},
};

const SLEEPING_MS: u64 = 5 * MINUTE_MS;

fn presence(online: bool, leaving_ms: Option<u64>) -> [WorkerPresence; 1] {
    [WorkerPresence {
        node: node(),
        online,
        reported: true,
        leaving_ms,
    }]
}

fn sleeps_for(instance: &Instance) -> Option<SleepReason> {
    instance.sleep.as_ref().map(|sleep| sleep.reason)
}

#[test]
fn test_a_host_that_goes_down_keeps_the_memory_of_sandboxes_and_stops_plain_replicas() -> Result {
    let mut store = testing::store()?;
    let sandbox = store
        .create_instance(new_instance(RequestId::new(), small_spec("sandbox")))?
        .instance;
    let sandbox = sleepers::observe_running(&mut store, &sandbox)?;
    let spec: Spec = serde_json::from_value(serde_json::json!({
        "name": "web",
        "kind": "service",
        "image": "base",
        "egress": "none",
    }))?;
    let (_, replica) = sleepers::service(&mut store, spec)?;

    let now = sleepers::NOW;
    store.observe_leaving(&presence(true, Some(SLEEPING_MS)), now)?;
    store.empty_leaving(now)?;
    assert_eq!(
        sleeps_for(&store.find_instance(sandbox.id)?),
        Some(SleepReason::Reboot)
    );
    assert_eq!(sleeps_for(&store.find_instance(replica.id)?), None);
    let [worker]: [LeavingWorker; 1] = store
        .list_leaving_workers()?
        .try_into()
        .map_err(|_| "one worker leaves")?;
    assert!(worker.ending.contains(&replica.attempt));
    assert!(!worker.ending.contains(&sandbox.attempt));

    // Nothing starts there and nothing counts it as lost until it is due back.
    let refused = store.create_instance(new_instance(RequestId::new(), small_spec("late")));
    assert!(refused.is_err_and(|error| error.is_busy()));
    store.observe_leaving(&presence(false, None), now.after(SLEEPING_MS))?;
    store.observe_worker_availability(1, 0, &presence(false, None))?;
    store.observe_worker_availability(1, SLEEPING_MS, &presence(false, None))?;
    assert!(store.worker_unavailable(node())?.is_none());

    store.observe_leaving(&presence(false, None), overdue(&worker))?;
    assert_eq!(store.list_leaving_workers()?, []);
    Ok(())
}

fn overdue(worker: &LeavingWorker) -> UnixMillis {
    worker.back_by.after(1)
}
