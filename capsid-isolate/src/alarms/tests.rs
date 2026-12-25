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
}
