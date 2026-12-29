use std::{
    collections::BTreeMap,
    mem,
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_core::sync::lock;
use capsid_model::{
    ReporterId, RouteId,
    edge::{Answers, Traffic, Used},
};

// What this worker's edge carried and no leader has counted yet.
#[derive(Clone)]
pub(crate) struct Uncounted(Arc<Mutex<State>>);

struct State {
    open: BTreeMap<RouteId, Used>,

    answers: BTreeMap<RouteId, Answers>,

    // Sent, and maybe counted already, so it goes out again as it is.
    sent: Traffic,
}

impl Default for Uncounted {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(State {
            open: BTreeMap::new(),
            answers: BTreeMap::new(),
            sent: Traffic {
                edge: ReporterId::new(),
                sequence: 0,
                routes: BTreeMap::new(),
                answers: BTreeMap::new(),
            },
        })))
    }
}

impl Uncounted {
    pub(crate) fn add(&self, route: RouteId, used: Used) {
        let mut state = lock(&self.0);
        let total = state.open.entry(route).or_default();
        total.requests += used.requests;
        total.bytes += used.bytes;
    }

    pub(crate) fn answered(&self, route: RouteId, status: u16, took: Duration) {
        let mut state = lock(&self.0);
        let answers = state.answers.entry(route).or_default();
        *answers.statuses.entry(status).or_default() += 1;
        answers.times.observe(took);
    }

    pub(crate) fn batch(&self) -> Option<Traffic> {
        let mut state = lock(&self.0);
        if empty(&state.sent) {
            state.sent.routes = mem::take(&mut state.open);
            state.sent.answers = mem::take(&mut state.answers);
            state.sent.sequence += 1;
        }
        Some(state.sent.clone()).filter(|traffic| !empty(traffic))
    }

    pub(crate) fn counted(&self, sequence: u64) {
        let mut state = lock(&self.0);
        if state.sent.sequence == sequence {
            state.sent.routes.clear();
            state.sent.answers.clear();
        }
    }
}

fn empty(traffic: &Traffic) -> bool {
    traffic.routes.is_empty() && traffic.answers.is_empty()
}
