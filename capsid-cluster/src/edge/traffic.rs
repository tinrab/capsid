use std::{
    collections::BTreeMap,
    mem,
    sync::{Arc, Mutex},
};

use capsid_core::sync::lock;
use capsid_model::{
    ReporterId, RouteId,
    edge::{Traffic, Used},
};

// What this worker's edge carried and no leader has counted yet.
#[derive(Clone)]
pub(crate) struct Uncounted(Arc<Mutex<State>>);

struct State {
    open: BTreeMap<RouteId, Used>,
    // Sent, and maybe counted already, so it goes out again as it is.
    sent: Traffic,
}

impl Default for Uncounted {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(State {
            open: BTreeMap::new(),
            sent: Traffic {
                edge: ReporterId::new(),
                sequence: 0,
                routes: BTreeMap::new(),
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

    pub(crate) fn batch(&self) -> Option<Traffic> {
        let mut state = lock(&self.0);
        if state.sent.routes.is_empty() {
            state.sent.routes = mem::take(&mut state.open);
            state.sent.sequence += 1;
        }
        Some(state.sent.clone()).filter(|traffic| !traffic.routes.is_empty())
    }

    pub(crate) fn counted(&self, sequence: u64) {
        let mut state = lock(&self.0);
        if state.sent.sequence == sequence {
            state.sent.routes.clear();
        }
    }
}
