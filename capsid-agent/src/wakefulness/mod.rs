use std::{
    collections::VecDeque,
    io::{Read, Write},
    sync::{Condvar, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

use capsid_core::{
    Category,
    sync::lock,
    units::{HOUR_MS, KIB, SECOND_MS, bytes_usize},
};
use capsid_guest::{Error, Result};
use capsid_protocol::{
    checkpoint::Notice,
    guest::{
        LifecycleEvent, LifecycleEventKind, LifecyclePage, PATH_PREFIX, SELF_EVENTS_PATH,
        SELF_HOLD_PATH,
    },
    time::UnixMillis,
};
use serde::Deserialize;

use crate::local_api::{Answer, Head, body, parameters, reply};

// The newest events a program can still read.
const MAX_EVENTS: usize = 64;

const PAGE_TIMEOUT: Duration = Duration::from_secs(30);

const MAX_HOLD_MS: u64 = HOUR_MS;

// How long a capture waits for the programs reading events to hear that the
// sandbox is about to be captured, before it stops them.
const NOTICE_TIMEOUT: Duration = Duration::from_secs(1);

const MAX_BODY_BYTES: usize = bytes_usize(KIB);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Hold {
    hold_ms: u64,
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
    events: VecDeque<LifecycleEvent>,

    last: u64,

    held_until: Option<Instant>,

    // Programs waiting for an event.
    waiting: usize,
}

impl State {
    fn push(&mut self, kind: LifecycleEventKind) {
        self.last += 1;
        self.events.push_back(LifecycleEvent {
            sequence: self.last,
            kind,
        });
        if self.events.len() > MAX_EVENTS {
            self.events.pop_front();
        }
    }
}

impl Wakefulness {
    pub(crate) fn record(&self, kind: LifecycleEventKind) {
        let mut state = lock(&self.state);
        state.push(kind);
        self.changed.notify_all();
    }

    // Records a stop that waits for a program's answer; the host tells it once
    // per stop.
    pub(crate) fn record_stopping(&self, reason: String, deadline_at: UnixMillis) {
        let mut state = lock(&self.state);
        let told = state.events.iter().any(|event| {
            matches!(event.kind, LifecycleEventKind::Stopping { deadline_at: at, .. } if at == deadline_at)
        });
        if told {
            return;
        }

        state.push(LifecycleEventKind::Stopping {
            reason,
            deadline_at,
        });
        self.changed.notify_all();
    }

    // Records that the sandbox is about to be captured, and gives the
    // programs waiting for events a moment to hear it before they stop.
    pub(crate) fn notify_sleeping(&self, notice: Notice) {
        self.record(LifecycleEventKind::Sleeping {
            for_memory: notice == Notice::ForMemory,
        });
        let deadline = Instant::now() + NOTICE_TIMEOUT;
        let mut state = lock(&self.state);
        while state.waiting > 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }

            state = self.wait(state, left);
        }
    }

    fn page(&self, after: u64, wait: Duration) -> LifecyclePage {
        let deadline = Instant::now() + wait.min(PAGE_TIMEOUT);
        let mut state = lock(&self.state);
        state.waiting += 1;
        loop {
            let events: Vec<LifecycleEvent> = state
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
                return LifecyclePage { events, next };
            }

            state = self.wait(state, left);
        }
    }

    // A hold of zero lets the sandbox go.
    fn hold(&self, hold_ms: u64, now: Instant) -> Result<()> {
        if hold_ms > MAX_HOLD_MS {
            return Err(Error::invalid(format!(
                "a hold lasts at most {} seconds",
                MAX_HOLD_MS / SECOND_MS
            )));
        }

        lock(&self.state).held_until = (hold_ms > 0).then(|| now + Duration::from_millis(hold_ms));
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
            wakefulness.hold(hold.hold_ms, Instant::now())?;
            Ok(Answer::json(serde_json::json!({ "hold_ms": hold.hold_ms })))
        }
        _ => Err(Error::failure(
            Category::Unsupported,
            "the sandbox's lifecycle path takes no such method",
        )),
    }
}

fn page_query(query: &str) -> Result<(u64, Duration)> {
    let (mut after, mut wait) = (0, Duration::ZERO);
    for (name, value) in parameters(query)? {
        let number = || {
            value
                .parse::<u64>()
                .map_err(|error| Error::invalid(format!("{name} is a number")).with_source(error))
        };
        match name.as_str() {
            "after" => after = number()?,
            "wait_ms" => wait = Duration::from_millis(number()?),
            _ => {}
        }
    }
    Ok((after, wait))
}
