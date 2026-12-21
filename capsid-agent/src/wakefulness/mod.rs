use std::{
    collections::VecDeque,
    io::{Read, Write},
    sync::{Condvar, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

use capsid_core::{Category, sync::lock};
use capsid_guest::{Error, Result};
use capsid_protocol::guest::{PATH_PREFIX, SELF_EVENTS_PATH, SELF_HOLD_PATH};
use serde::{Deserialize, Serialize};

use crate::local_api::{Answer, Head, body, reply};

// The newest events a program can still read.
const MAX_EVENTS: usize = 64;

const MAX_WAIT: Duration = Duration::from_secs(30);

const MAX_HOLD_SECONDS: u64 = 3600;

// How long a capture waits for the programs reading events to hear that the
// sandbox is about to be captured, before it stops them.
const NOTICE_WAIT: Duration = Duration::from_secs(1);

const MAX_BODY_BYTES: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum EventKind {
    // About to be captured: it falls asleep, or a checkpoint or a move takes it.
    Sleeping,

    Woke,

    Forked,

    // A checkpoint was taken and the sandbox went on without stopping.
    Resumed,

    // The sandbox went back to what it was at its last save, since it ended or
    // its host was lost.
    Restored,

    // The host will stop the sandbox once a program answers `POST
    // /v1/self/stop`, or at the deadline.
    Stopping,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct Event {
    // Numbered from 1 within the boot.
    sequence: u64,

    kind: EventKind,

    // How long the sandbox was captured, by the host's clock.
    #[serde(skip_serializing_if = "Option::is_none")]
    slept_ms: Option<u64>,

    // How long before the restore the save was taken, which is what the sandbox
    // did since and no longer knows.
    #[serde(skip_serializing_if = "Option::is_none")]
    lost_ms: Option<u64>,

    // Why the host stops the sandbox, and by when, in milliseconds since the
    // epoch.
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,

    #[serde(skip_serializing_if = "Option::is_none")]
    deadline_ms: Option<u64>,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
struct Page {
    events: Vec<Event>,

    // The sequence to read after next time.
    next: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Hold {
    seconds: u64,
}

// What the sandbox tells its own programs about its lifecycle, and the hold
// one of them keeps on it.
#[derive(Default)]
pub(crate) struct Wakefulness {
    state: Mutex<State>,

    changed: Condvar,
}

#[derive(Default)]
struct State {
    events: VecDeque<Event>,

    last: u64,

    held_until: Option<Instant>,

    // Programs waiting for an event.
    waiting: usize,
}

impl Wakefulness {
    // `missed_ms` is the time between the capture that the sandbox comes from and
    // now.
    pub(crate) fn record(&self, kind: EventKind, missed_ms: Option<u64>) {
        let (slept_ms, lost_ms) = if kind == EventKind::Restored {
            (None, missed_ms)
        } else {
            (missed_ms, None)
        };
        self.push(Event {
            sequence: 0,
            kind,
            slept_ms,
            lost_ms,
            reason: None,
            deadline_ms: None,
        });
    }

    // Records a stop that waits for a program's answer; the host tells it once
    // per stop.
    pub(crate) fn record_stopping(&self, reason: String, deadline_ms: u64) {
        let told = lock(&self.state).events.iter().any(|event| {
            event.kind == EventKind::Stopping && event.deadline_ms == Some(deadline_ms)
        });
        if told {
            return;
        }

        self.push(Event {
            sequence: 0,
            kind: EventKind::Stopping,
            slept_ms: None,
            lost_ms: None,
            reason: Some(reason),
            deadline_ms: Some(deadline_ms),
        });
    }

    fn push(&self, mut event: Event) {
        let mut state = lock(&self.state);
        state.last += 1;
        event.sequence = state.last;
        state.events.push_back(event);
        if state.events.len() > MAX_EVENTS {
            state.events.pop_front();
        }

        self.changed.notify_all();
    }

    // Records that the sandbox is about to be captured, and gives the
    // programs waiting for events a moment to hear it before they stop.
    pub(crate) fn notify_sleeping(&self) {
        self.record(EventKind::Sleeping, None);
        let deadline = Instant::now() + NOTICE_WAIT;
        let mut state = lock(&self.state);
        while state.waiting > 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }

            state = self.wait(state, left);
        }
    }

    fn page(&self, after: u64, wait: Duration) -> Page {
        let deadline = Instant::now() + wait.min(MAX_WAIT);
        let mut state = lock(&self.state);
        state.waiting += 1;
        loop {
            let events: Vec<Event> = state
                .events
                .iter()
                .filter(|event| event.sequence > after)
                .cloned()
                .collect();
            let left = deadline.saturating_duration_since(Instant::now());
            if !events.is_empty() || left.is_zero() {
                state.waiting -= 1;
                self.changed.notify_all();
                let next = events.last().map_or(after, |event| event.sequence);
                return Page { events, next };
            }

            state = self.wait(state, left);
        }
    }

    // A hold of zero seconds lets the sandbox go.
    fn hold(&self, seconds: u64, now: Instant) -> Result<()> {
        if seconds > MAX_HOLD_SECONDS {
            return Err(Error::invalid(format!(
                "a hold lasts at most {MAX_HOLD_SECONDS} seconds"
            )));
        }

        lock(&self.state).held_until = (seconds > 0).then(|| now + Duration::from_secs(seconds));
        Ok(())
    }

    pub(crate) fn held(&self, now: Instant) -> bool {
        lock(&self.state)
            .held_until
            .is_some_and(|until| now < until)
    }

    fn wait<'a>(&self, state: MutexGuard<'a, State>, timeout: Duration) -> MutexGuard<'a, State> {
        self.changed
            .wait_timeout(state, timeout)
            .unwrap_or_else(PoisonError::into_inner)
            .0
    }
}

// Whether the request is one the agent answers from here.
pub(crate) fn serves(head: &Head) -> bool {
    if !head.whole() {
        return false;
    }

    let (path, _) = head.route();
    let Some(path) = path.strip_prefix(PATH_PREFIX) else {
        return false;
    };
    path == SELF_EVENTS_PATH || path == SELF_HOLD_PATH
}

// Answers one request about the sandbox's lifecycle, then closes the
// connection.
pub(crate) fn serve(wakefulness: &Wakefulness, head: &Head, local: &mut (impl Read + Write)) {
    let answer =
        body(head, local, MAX_BODY_BYTES).and_then(|body| handle(wakefulness, head, &body));
    reply(local, answer);
}

fn handle(wakefulness: &Wakefulness, head: &Head, body: &[u8]) -> Result<Answer> {
    let (path, query) = head.route();
    let path = path.strip_prefix(PATH_PREFIX).unwrap_or(path);
    match (path, head.method()) {
        (SELF_EVENTS_PATH, "GET") => {
            let (after, wait) = page_query(query.unwrap_or_default())?;
            Ok(Answer::json(serde_json::to_value(
                wakefulness.page(after, wait),
            )?))
        }
        (SELF_HOLD_PATH, "POST") => {
            let hold: Hold = serde_json::from_slice(body)?;
            wakefulness.hold(hold.seconds, Instant::now())?;
            Ok(Answer::json(serde_json::json!({ "seconds": hold.seconds })))
        }
        _ => Err(Error::failure(
            Category::Unsupported,
            "the sandbox's lifecycle path takes no such method",
        )),
    }
}

fn page_query(query: &str) -> Result<(u64, Duration)> {
    let (mut after, mut wait) = (0, Duration::ZERO);
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        let number = || {
            value
                .parse::<u64>()
                .map_err(|error| Error::invalid(format!("{name} is a number")).with_source(error))
        };
        match name {
            "after" => after = number()?,
            "wait_ms" => wait = Duration::from_millis(number()?),
            _ => {}
        }
    }
    Ok((after, wait))
}

#[cfg(test)]
mod tests;
