mod replicas;

use std::time::Instant;

use capsid_core::{testing::Result, units::MINUTE_MS};
use capsid_model::InstanceSpec;

use super::*;
use crate::{
    ControllerStore,
    testing::{
        self, new_instance,
        sleepers::{NOW, captured, observe_running},
        spec,
    },
};

fn running(store: &mut ControllerStore, name: &str) -> Result<Instance> {
    let spec = InstanceSpec {
        sleep_after_ms: Some(10 * MINUTE_MS),
        ..spec(name)
    };
    testing::running_instance(store, new_instance(RequestId::new(), spec))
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
    assert_eq!(
        store.find_checkpoint(sleep.checkpoint)?.purpose,
        Purpose::Sleep
    );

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
    store.observe_checkpoint(&restored, NOW)?;
    store.advance_sleep(NOW, Instant::now())?;
    let awake = store.find_instance(before.id)?;
    assert_eq!((awake.sleep, awake.sleep_error), (None, None));
    assert_eq!(store.find_checkpoint(record.id)?.state, State::Deleting);
    assert!(matches!(store.wake_instance(before.id, NOW)?, Wake::Awake));
    Ok(())
}
