use std::{collections::BTreeMap, time::Instant};

use capsid_core::{testing::Result, units::MINUTE_MS};
use capsid_model::{
    CheckpointId, InstanceSpec, ObservedState, OperationKind, checkpoint::Checkpoint,
};

use super::*;
use crate::{
    ControllerStore,
    testing::{self, new_instance, spec},
};

const NOW: UnixMillis = UnixMillis::from_ms(1_800_000_000_000);

fn running(store: &mut ControllerStore, name: &str) -> Result<Instance> {
    let spec = InstanceSpec {
        sleep_after_ms: Some(10 * MINUTE_MS),
        ..spec(name)
    };
    let instance = store
        .create_instance(new_instance(RequestId::new(), spec))?
        .instance;
    observe_running(store, &instance)
}

fn observe_running(store: &mut ControllerStore, instance: &Instance) -> Result<Instance> {
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
    )?;
    Ok(store.find_instance(instance.id)?)
}

// What the source worker and the checkpoint poll report once the capture is
// written and the sandbox stopped.
fn captured(store: &mut ControllerStore, id: CheckpointId) -> Result<Checkpoint> {
    let mut record = store.find_checkpoint(id)?;
    record.state = State::Captured;
    store.observe_checkpoint(&record)?;
    store.observe_instance(
        record.instance,
        record.source_attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    record.state = State::Ready;
    store.observe_checkpoint(&record)?;
    Ok(record)
}

fn checkpoint_of(instance: &Instance) -> Result<CheckpointId> {
    Ok(instance
        .sleep
        .as_ref()
        .ok_or("the sandbox is awake")?
        .checkpoint)
}

#[test]
fn test_a_sandbox_sleeps_in_an_in_place_checkpoint_and_one_restore_wakes_it() -> Result {
    let mut store = testing::store()?;
    let before = running(&mut store, "agent")?;
    let request = RequestId::new();
    let asleep = store.sleep_instance(before.id, request, SleepReason::Requested, NOW)?;
    assert_eq!(asleep.desired, DesiredState::Stopped);
    let sleep = asleep.sleep.clone().ok_or("no sleep")?;
    assert_eq!((sleep.since, sleep.reason), (NOW, SleepReason::Requested));
    assert_eq!(
        store.sleep_instance(before.id, request, SleepReason::Requested, NOW)?,
        asleep
    );
    assert!(store.find_checkpoint(sleep.checkpoint)?.in_place);

    // Asleep until the capture is ready, then one restore for every caller.
    assert!(matches!(
        store.wake_instance(before.id, NOW)?,
        Wake::Waking(None)
    ));
    let record = captured(&mut store, sleep.checkpoint)?;
    assert!(store.find_instance(before.id)?.asleep());
    let Wake::Waking(Some(operation)) = store.wake_instance(before.id, NOW)? else {
        return Err("the wake asked for no restore".into());
    };
    assert_eq!(operation.action, OperationKind::Start);
    assert!(matches!(
        store.wake_instance(before.id, NOW)?,
        Wake::Waking(Some(again)) if again.id == operation.id
    ));
    let waking = store.find_instance(before.id)?;
    assert_ne!(waking.attempt, before.attempt);
    assert!(!waking.asleep());

    // The restore settles; the sleep ends and its checkpoint goes.
    observe_running(&mut store, &waking)?;
    let mut restored = store.find_checkpoint(record.id)?;
    restored.state = State::Ready;
    store.observe_checkpoint(&restored)?;
    store.advance_sleep(NOW, Instant::now())?;
    let awake = store.find_instance(before.id)?;
    assert_eq!((awake.sleep, awake.sleep_error), (None, None));
    assert_eq!(store.find_checkpoint(record.id)?.state, State::Deleting);
    assert!(matches!(store.wake_instance(before.id, NOW)?, Wake::Awake));
    Ok(())
}

#[test]
fn test_a_sleeping_sandbox_can_be_stopped_and_removed() -> Result {
    let mut store = testing::store()?;
    let instance = running(&mut store, "agent")?;
    let asleep = store.sleep_instance(instance.id, RequestId::new(), SleepReason::Idle, NOW)?;
    let checkpoint = checkpoint_of(&asleep)?;
    assert!(store.discard_sleep(instance.id).is_err());
    captured(&mut store, checkpoint)?;
    store.discard_sleep(instance.id)?;
    assert!(!store.find_instance(instance.id)?.asleep());
    assert_eq!(store.find_checkpoint(checkpoint)?.state, State::Deleting);
    store.request_operation(instance.id, RequestId::new(), OperationKind::Remove)?;
    Ok(())
}

#[test]
fn test_a_failed_capture_ends_the_sleep_with_its_reason() -> Result {
    let mut store = testing::store()?;
    let instance = running(&mut store, "agent")?;
    let asleep = store.sleep_instance(instance.id, RequestId::new(), SleepReason::Idle, NOW)?;
    let mut record = store.find_checkpoint(checkpoint_of(&asleep)?)?;
    record.state = State::Failed {
        error: "the disk is full".to_owned(),
        source_running: true,
    };
    store.observe_checkpoint(&record)?;
    store.advance_sleep(NOW, Instant::now())?;
    let current = store.find_instance(instance.id)?;
    assert_eq!(current.sleep, None);
    assert_eq!(current.sleep_error.as_deref(), Some("the disk is full"));
    Ok(())
}

#[test]
fn test_a_sandbox_sleeps_once_its_worker_reports_it_idle_for_sleep_after() -> Result {
    let mut store = testing::store()?;
    let instance = running(&mut store, "agent")?;
    let other = running(&mut store, "busy")?;
    let now = Instant::now();
    let reports = BTreeMap::from([
        (instance.attempt, None),
        (other.attempt, Some(NOW.after(9 * MINUTE_MS))),
    ]);
    store.commits().loads().record_busy(&reports, NOW, now);
    store.advance_sleep(NOW.after(9 * MINUTE_MS), now)?;
    assert!(!store.find_instance(instance.id)?.asleep());

    store.advance_sleep(NOW.after(10 * MINUTE_MS), now)?;
    let asleep = store.find_instance(instance.id)?;
    assert_eq!(
        asleep.sleep.map(|sleep| sleep.reason),
        Some(SleepReason::Idle)
    );
    assert!(!store.find_instance(other.id)?.asleep());

    // A sandbox no worker reported stays awake.
    let unheard = running(&mut store, "unheard")?;
    store.advance_sleep(NOW.after(60 * MINUTE_MS), now)?;
    assert!(!store.find_instance(unheard.id)?.asleep());
    Ok(())
}

#[test]
fn test_a_wake_keeps_the_lifetime_and_one_that_ends_asleep_ends_the_sleep() -> Result {
    let mut store = testing::store()?;
    let lived = |name| InstanceSpec {
        sleep_after_ms: Some(10 * MINUTE_MS),
        lifetime_ms: Some(60 * MINUTE_MS),
        ..spec(name)
    };
    let created = store
        .create_instance(new_instance(RequestId::new(), lived("agent")))?
        .instance;
    let before = observe_running(&mut store, &created)?;
    let ends = before.lifetime_ends.ok_or("no lifetime")?;
    let asleep = store.sleep_instance(before.id, RequestId::new(), SleepReason::Idle, NOW)?;
    captured(&mut store, checkpoint_of(&asleep)?)?;
    store.wake_instance(before.id, ends.before(1))?;
    let waking = store.find_instance(before.id)?;
    assert_ne!(waking.attempt, before.attempt);
    assert_eq!(waking.lifetime_ends, Some(ends));

    let created = store
        .create_instance(new_instance(RequestId::new(), lived("expired")))?
        .instance;
    let expired = observe_running(&mut store, &created)?;
    let ends = expired.lifetime_ends.ok_or("no lifetime")?;
    let asleep = store.sleep_instance(expired.id, RequestId::new(), SleepReason::Idle, NOW)?;
    let checkpoint = checkpoint_of(&asleep)?;
    captured(&mut store, checkpoint)?;
    store.advance_sleep(ends, Instant::now())?;
    let current = store.find_instance(expired.id)?;
    assert_eq!(
        (current.sleep, current.desired),
        (None, DesiredState::Stopped)
    );
    assert_eq!(store.find_checkpoint(checkpoint)?.state, State::Deleting);
    assert!(matches!(
        store.wake_instance(expired.id, ends)?,
        Wake::Awake
    ));
    Ok(())
}

#[test]
fn test_a_sandbox_sleeps_again_right_after_a_wake() -> Result {
    let mut store = testing::store()?;
    let before = running(&mut store, "agent")?;
    let asleep = store.sleep_instance(before.id, RequestId::new(), SleepReason::Idle, NOW)?;
    let record = captured(&mut store, checkpoint_of(&asleep)?)?;
    store.wake_instance(before.id, NOW)?;
    let waking = store.find_instance(before.id)?;
    let waking = observe_running(&mut store, &waking)?;
    assert!(
        store
            .sleep_instance(before.id, RequestId::new(), SleepReason::Requested, NOW)
            .is_err(),
        "a sandbox still waking can't sleep yet"
    );

    // The restore is done, but no cycle has ended the sleep yet.
    let mut restored = store.find_checkpoint(record.id)?;
    restored.state = State::Ready;
    store.observe_checkpoint(&restored)?;
    let again = store.sleep_instance(waking.id, RequestId::new(), SleepReason::Requested, NOW)?;
    let sleep = again.sleep.ok_or("no sleep")?;
    assert_ne!(sleep.checkpoint, record.id);
    assert_eq!(sleep.reason, SleepReason::Requested);
    assert_eq!(store.find_checkpoint(record.id)?.state, State::Deleting);
    Ok(())
}
