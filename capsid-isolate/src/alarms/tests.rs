use super::*;

fn target(key: &str) -> ObjectKey {
    (DurableClassId::new(), key.to_owned())
}

fn at(ms: u64) -> UnixMillis {
    UnixMillis::from_ms(ms)
}

#[test]
fn test_an_alarm_is_due_once_and_goes_after_a_run_that_succeeds() {
    let mut schedule = AlarmSchedule::default();
    let room = target("room");
    schedule.set(room.clone(), Some(at(1_000)), false);
    assert_eq!(schedule.next(), Some(at(1_000)));
    assert_eq!(schedule.due(at(999)), Vec::new());
    let due = schedule.due(at(1_000));
    assert_eq!(due.len(), 1);
    assert_eq!((due[0].at, due[0].retry), (at(1_000), 0));

    // A running alarm is not due again, and nothing else is next.
    assert_eq!(schedule.due(at(5_000)), Vec::new());
    assert_eq!(schedule.next(), None);
    schedule.ran(&room, Ran::Done, at(1_100));
    assert_eq!(schedule.len(), 0);
}

#[test]
fn test_a_failed_run_retries_with_backoff_and_gives_up_after_the_last() {
    let mut schedule = AlarmSchedule::default();
    let room = target("room");
    schedule.set(room.clone(), Some(at(0)), false);
    let mut now = at(0);
    let mut waits = Vec::new();
    for retry in 0..=MAX_RETRIES {
        let due = schedule.due(now);
        assert_eq!(due.len(), 1, "retry {retry}");
        assert_eq!(due[0].retry, retry);
        assert_eq!(due[0].at, at(0), "a retry keeps the stored time");
        assert_eq!(due[0].last(), retry == MAX_RETRIES);
        schedule.ran(&room, Ran::Failed, now);
        if let Some(next) = schedule.next() {
            waits.push(next.duration_since(now).as_secs());
            now = next;
        }
    }
    assert_eq!(waits, [2, 4, 8, 16, 32, 64]);
    assert_eq!(schedule.len(), 0);
}

#[test]
fn test_a_change_while_an_alarm_runs_wins_over_its_outcome() {
    let mut schedule = AlarmSchedule::default();
    let room = target("room");
    schedule.set(room.clone(), Some(at(100)), false);
    schedule.due(at(100));
    // The handler set the next alarm; its commit was acknowledged
    // before the run ended.
    schedule.set(room.clone(), Some(at(9_000)), false);
    schedule.ran(&room, Ran::Done, at(200));
    assert_eq!(schedule.next(), Some(at(9_000)));

    // A failed run that set a new alarm starts over at the new time.
    schedule.due(at(9_000));
    schedule.set(room.clone(), Some(at(20_000)), false);
    schedule.ran(&room, Ran::Failed, at(9_100));
    let due = schedule.due(at(20_000));
    assert_eq!((due[0].at, due[0].retry), (at(20_000), 0));

    // A handler that sets the time it ran for runs again.
    schedule.due(at(20_000));
    schedule.set(room.clone(), Some(at(20_000)), true);
    schedule.ran(&room, Ran::Done, at(20_050));
    assert_eq!(schedule.next(), Some(at(20_000)));

    // The same time from an object that opens keeps a retry's wait.
    schedule.due(at(20_000));
    schedule.ran(&room, Ran::Failed, at(20_100));
    schedule.set(room.clone(), Some(at(20_000)), false);
    assert_eq!(schedule.next(), Some(at(22_100)));

    // A clear while it runs leaves nothing to retry.
    schedule.due(at(22_100));
    schedule.set(room.clone(), None, false);
    schedule.ran(&room, Ran::Failed, at(20_100));
    assert_eq!(schedule.len(), 0);
}

#[test]
fn test_the_index_does_not_override_what_an_object_said() {
    let mut schedule = AlarmSchedule::default();
    let room = target("room");
    schedule.set(room.clone(), Some(at(500)), false);
    schedule.listed(room.clone(), at(100));
    assert_eq!(schedule.next(), Some(at(500)));
    let other = target("other");
    schedule.listed(other.clone(), at(100));
    assert_eq!(schedule.next(), Some(at(100)));
    schedule.retain(|target| *target != other);
    assert_eq!(schedule.next(), Some(at(500)));
}

#[test]
fn test_an_undelivered_alarm_is_tried_again_without_counting() {
    let mut schedule = AlarmSchedule::default();
    let room = target("room");
    schedule.set(room.clone(), Some(at(0)), false);
    schedule.due(at(0));
    schedule.ran(&room, Ran::Undelivered, at(10));
    let due = schedule.due(at(2_010));
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].retry, 0);
}
