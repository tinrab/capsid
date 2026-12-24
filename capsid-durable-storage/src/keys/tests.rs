use std::{num::NonZeroU16, time::Duration};

use capsid_core::{Category, testing::Result};
use capsid_model::{DurableClassId, InstanceId, ProjectId, durable::Limits};
use tokio::time;

use super::*;

fn seat(serial: bool) -> Seat {
    Seat {
        class: DurableClassId::new(),
        project: ProjectId::DEFAULT,
        key: "room-42".to_owned(),
        instance: InstanceId::new(),
        generation: 3,
        since: 1,
        port: NonZeroU16::MIN,
        serial,
        shard: Some(7),
        clients: Vec::new(),
        limits: Limits::default(),
    }
}

// What the project's `durable_waiting` ceiling allows in the test below.
const WAITING: u64 = 4;

const DUE_AT: UnixMillis = UnixMillis::from_ms(1_700_000_000_000);

#[tokio::test(start_paused = true)]
async fn test_a_serial_sandbox_takes_one_request_at_a_time_and_refuses_past_the_queue() -> Result {
    let keys = Keys::default();
    let mut seat = seat(true);
    seat.limits.waiting = WAITING;
    let first = keys.enter(&seat).await?;

    // The second waits for the first.
    let waiting = {
        let (keys, seat) = (keys.clone(), seat.clone());
        tokio::spawn(async move { keys.enter(&seat).await.map(|_turn| ()) })
    };
    time::sleep(Duration::from_millis(10)).await;
    assert!(!waiting.is_finished());

    // The queue holds as many as the ceiling, the first's waiter among them.
    let mut queued = Vec::new();
    for _ in 1..WAITING {
        let (keys, seat) = (keys.clone(), seat.clone());
        queued.push(tokio::spawn(async move {
            keys.enter(&seat).await.map(|_turn| ())
        }));
    }
    time::sleep(Duration::from_millis(10)).await;
    let refused = keys
        .enter(&seat)
        .await
        .err()
        .ok_or("a full queue took a request")?;
    assert_eq!(refused.category(), Category::Busy);

    drop(first);
    waiting.await??;
    for queued in queued {
        queued.await??;
    }

    // Every request counted, the refused one aside, and none is open now.
    let (activity, _) = keys.report();
    assert_eq!(activity.len(), 1);
    assert_eq!(activity[0].requests, WAITING + 1);
    assert!(!activity[0].open);
    let (activity, _) = keys.report();
    assert_eq!(activity, [] as [Activity; 0]);
    Ok(())
}

#[tokio::test]
async fn test_requests_run_side_by_side_unless_serial_and_an_open_one_keeps_the_key_active()
-> Result {
    let keys = Keys::default();
    let seat = seat(false);
    let first = keys.enter(&seat).await?;
    let second = keys.enter(&seat).await?;
    drop(second);

    let (activity, alarms) = keys.report();
    assert_eq!(activity.len(), 1);
    assert_eq!((activity[0].requests, activity[0].open), (2, true));
    assert_eq!(alarms, [] as [KeyAlarm; 0]);

    // Without new requests, the open one is reported again.
    let (activity, _) = keys.report();
    assert_eq!((activity[0].requests, activity[0].open), (0, true));
    drop(first);
    assert_eq!(keys.report().0, [] as [Activity; 0]);
    Ok(())
}

#[tokio::test]
async fn test_an_alarm_is_reported_once_and_a_failed_report_puts_everything_back() -> Result {
    let keys = Keys::default();
    let seat = seat(false);
    drop(keys.enter(&seat).await?);
    keys.alarm(&seat, Some(DUE_AT));
    let (activity, alarms) = keys.report();
    assert_eq!(alarms.len(), 1);
    assert_eq!(alarms[0].due_at, Some(DUE_AT));
    assert_eq!(alarms[0].generation, 3);

    keys.restore(&activity, &alarms);
    let (again, alarms) = keys.report();
    assert_eq!(again, activity);
    assert_eq!(alarms[0].due_at, Some(DUE_AT));

    keys.alarm(&seat, None);
    let (_, alarms) = keys.report();
    assert_eq!(alarms[0].due_at, None);
    assert_eq!(keys.report().1, [] as [KeyAlarm; 0]);
    Ok(())
}
