use std::{sync::Arc, thread};

use capsid_core::testing::Result;

use super::*;

#[test]
fn test_events_are_numbered_within_the_boot_and_read_after_a_sequence() {
    let wakefulness = Wakefulness::default();
    assert_eq!(
        wakefulness.page(0, Duration::ZERO),
        Page {
            events: Vec::new(),
            next: 0
        }
    );
    wakefulness.record(EventKind::Sleeping, None);
    wakefulness.record(EventKind::Woke, Some(90_000));
    let page = wakefulness.page(0, Duration::ZERO);
    assert_eq!(page.next, 2);
    assert_eq!(
        page.events
            .iter()
            .map(|event| event.kind)
            .collect::<Vec<_>>(),
        [EventKind::Sleeping, EventKind::Woke]
    );
    assert_eq!(page.events[1].slept_ms, Some(90_000));
    let later = wakefulness.page(1, Duration::ZERO);
    assert_eq!(
        (later.events.len(), later.next),
        (1, 2),
        "a reader resumes past what it read"
    );

    for _ in 0..MAX_EVENTS {
        wakefulness.record(EventKind::Forked, None);
    }
    let kept = wakefulness.page(0, Duration::ZERO);
    assert_eq!(kept.events.len(), MAX_EVENTS);
    assert_eq!(kept.events[0].sequence, 3);
}

#[test]
fn test_a_stop_is_told_once_with_its_reason_and_deadline() {
    let wakefulness = Wakefulness::default();
    wakefulness.record_stopping("drain".to_owned(), 60_000);
    wakefulness.record_stopping("drain".to_owned(), 60_000);
    let page = wakefulness.page(0, Duration::ZERO);
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].kind, EventKind::Stopping);
    assert_eq!(page.events[0].reason.as_deref(), Some("drain"));
    assert_eq!(page.events[0].deadline_ms, Some(60_000));
}

#[test]
fn test_a_reader_waits_for_the_next_event() -> Result {
    let wakefulness = Arc::new(Wakefulness::default());
    let reader = Arc::clone(&wakefulness);
    let waiting = thread::spawn(move || reader.page(0, MAX_WAIT));
    while lock(&wakefulness.state).waiting == 0 {
        thread::yield_now();
    }

    // The capture waits until the reader has its answer.
    wakefulness.notify_sleeping();
    assert_eq!(lock(&wakefulness.state).waiting, 0);
    let page = waiting.join().map_err(|_| "the reader panicked")?;
    assert_eq!(page.events[0].kind, EventKind::Sleeping);
    Ok(())
}

#[test]
fn test_a_hold_lasts_its_seconds_up_to_an_hour_and_zero_lets_go() -> Result {
    let wakefulness = Wakefulness::default();
    let now = Instant::now();
    assert!(!wakefulness.held(now));
    wakefulness.hold(60, now)?;
    assert!(wakefulness.held(now + Duration::from_secs(59)));
    assert!(!wakefulness.held(now + Duration::from_secs(60)));
    assert!(wakefulness.hold(MAX_HOLD_SECONDS + 1, now).is_err());
    assert!(wakefulness.held(now), "a refused hold leaves the last one");
    wakefulness.hold(0, now)?;
    assert!(!wakefulness.held(now));
    Ok(())
}

#[test]
fn test_the_event_query_takes_after_and_a_wait() -> Result {
    assert_eq!(page_query("")?, (0, Duration::ZERO));
    assert_eq!(
        page_query("after=4&wait_ms=2500")?,
        (4, Duration::from_millis(2500))
    );
    assert!(page_query("after=soon").is_err());
    Ok(())
}
