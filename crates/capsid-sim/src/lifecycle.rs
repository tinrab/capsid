// What a sandbox's guest agent answers itself, instead of passing it to the
// worker: the events of its lifecycle, and the hold that keeps it awake.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{Query, State},
    routing::{get, post},
};
use capsid_core::sync::lock;
use capsid_protocol::guest::{
    LifecycleEvent, LifecycleEventKind, LifecyclePage, PATH_PREFIX, SELF_EVENTS_PATH,
    SELF_HOLD_PATH,
};
use serde::{Deserialize, Serialize};
use tokio::{sync::watch, time};

const PAGE_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PageQuery {
    #[serde(default)]
    after: u64,

    #[serde(default)]
    wait_ms: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Hold {
    hold_ms: u64,
}

#[derive(Default)]
pub(crate) struct Lifecycle {
    events: Mutex<Vec<LifecycleEvent>>,

    last: watch::Sender<u64>,
}

impl Lifecycle {
    // Records an event, unless the sandbox was told the same before.
    pub(crate) fn record(&self, kind: LifecycleEventKind) {
        let mut events = lock(&self.events);
        if events.iter().any(|event| event.kind == kind) {
            return;
        }

        let sequence = events.last().map_or(1, |event| event.sequence + 1);
        events.push(LifecycleEvent { sequence, kind });
        self.last.send_replace(sequence);
    }

    async fn page(&self, after: u64, wait: Duration) -> LifecyclePage {
        let mut last = self.last.subscribe();
        // It waits no longer, and answers without an event.
        let _ = time::timeout(wait.min(PAGE_TIMEOUT), last.wait_for(|last| *last > after)).await;
        let events: Vec<LifecycleEvent> = lock(&self.events)
            .iter()
            .filter(|event| event.sequence > after)
            .cloned()
            .collect();
        let next = events.last().map_or(after, |event| event.sequence);
        LifecyclePage { events, next }
    }

    pub(crate) fn router(self: Arc<Self>) -> Router {
        Router::new()
            .route(&format!("{PATH_PREFIX}{SELF_EVENTS_PATH}"), get(events))
            .route(&format!("{PATH_PREFIX}{SELF_HOLD_PATH}"), post(hold))
            .with_state(self)
    }
}

async fn events(
    State(lifecycle): State<Arc<Lifecycle>>,
    Query(query): Query<PageQuery>,
) -> Json<LifecyclePage> {
    let wait = Duration::from_millis(query.wait_ms);
    Json(lifecycle.page(query.after, wait).await)
}

// Nothing here falls asleep, so a hold has nothing to keep awake.
async fn hold(Json(hold): Json<Hold>) -> Json<Hold> {
    Json(hold)
}
