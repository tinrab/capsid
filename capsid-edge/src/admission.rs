use std::{
    collections::{HashMap, hash_map::DefaultHasher},
    hash::{Hash, Hasher as _},
    num::NonZeroU16,
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_client::Attachment;
use capsid_core::sync::lock;
use capsid_error::Error;
use capsid_host::net::ErrorLog;
use capsid_model::{
    AttemptId, RouteId,
    edge::{Destination, Limits, Table, TableRoute},
    private_network::{Canary, Endpoint},
    publication,
};
use tokio::{
    sync::watch,
    time::{self, Instant},
};

use crate::{
    refusal::Refusal,
    upstream::{Connected, Upstream},
};

// A slot at a replica may become free through another edge, which this one
// can't see.
pub(crate) const RETRY_INTERVAL: Duration = Duration::from_millis(100);

// The requests that this edge carries.
#[derive(Clone, Default)]
pub(crate) struct Admission(Arc<Shared>);

struct Shared {
    counts: Mutex<Counts>,
    freed: watch::Sender<()>,
    errors: ErrorLog,
}

impl Default for Shared {
    fn default() -> Self {
        Self {
            counts: Mutex::default(),
            freed: watch::Sender::default(),
            errors: ErrorLog::new("the edge can't reach a replica"),
        }
    }
}

#[derive(Default)]
struct Counts {
    active: HashMap<AttemptId, u32>,
    waiting: HashMap<RouteId, u32>,
}

// A slot at a replica, until it is dropped.
pub(crate) struct Lease {
    shared: Arc<Shared>,
    attempt: AttemptId,
    // A slot whose replica took no request wakes no one: the request that tried
    // it would wake itself, again and again.
    open: bool,
}

impl Drop for Lease {
    fn drop(&mut self) {
        release(&mut lock(&self.shared.counts).active, &self.attempt);
        if self.open {
            self.shared.freed.send_replace(());
        }
    }
}

pub(crate) struct Queued {
    shared: Arc<Shared>,
    route: RouteId,
}

impl Drop for Queued {
    fn drop(&mut self) {
        release(&mut lock(&self.shared.counts).waiting, &self.route);
    }
}

fn release<K: Eq + Hash>(counts: &mut HashMap<K, u32>, key: &K) {
    if let Some(count) = counts.get_mut(key) {
        *count -= 1;
        if *count == 0 {
            counts.remove(key);
        }
    }
}

pub(crate) struct Admitted {
    pub stream: Attachment,
    pub lease: Lease,
}

impl Admission {
    // Finds a replica with a free slot and connects to it. Without one, the
    // request waits, which is what wakes the service or makes it larger.
    pub(crate) async fn enter(
        &self,
        upstream: &dyn Upstream,
        route: &TableRoute,
        sticky: Option<&[u8]>,
        deadline: Option<Instant>,
    ) -> Result<Admitted, Refusal> {
        let limits = &route.limits;
        let patience = Instant::now() + limits.wait_timeout();
        let patience = deadline.map_or(patience, |deadline| deadline.min(patience));
        let mut table = upstream.table();
        let mut freed = self.0.freed.subscribe();
        let mut queued = None;
        loop {
            freed.borrow_and_update();
            let current = destination(&table.borrow_and_update(), route.id);
            let Some(Destination::Service {
                workload,
                port,
                backends,
                canary,
                wakes,
                ..
            }) = current
            else {
                return Err(Refusal::Unavailable);
            };
            if backends.is_empty() && !wakes {
                return Err(Refusal::Unavailable);
            }

            let order = self.order(upstream, backends, canary.as_ref(), sticky);
            if let Some(admitted) = self.connect(upstream, order, port, limits).await {
                return Ok(admitted);
            }

            if queued.is_none() {
                queued = Some((self.queue(route)?, upstream.wait(workload)));
            }

            tokio::select! {
                _ = table.changed() => {}
                _ = freed.changed() => {}
                () = time::sleep(RETRY_INTERVAL) => {}
                () = time::sleep_until(patience) => return Err(Refusal::TimedOut),
            }
        }
    }

    async fn connect(
        &self,
        upstream: &dyn Upstream,
        backends: Vec<Endpoint>,
        port: NonZeroU16,
        limits: &Limits,
    ) -> Option<Admitted> {
        for backend in backends {
            let Some(mut lease) = self.take(backend.attempt, limits.max_concurrency) else {
                continue;
            };
            // Nothing was sent yet, so another replica can take the request.
            match upstream.connect(backend, port).await {
                Ok(Connected::Open(stream)) => {
                    lease.open = true;
                    return Some(Admitted { stream, lease });
                }
                Ok(Connected::Full | Connected::Moved) => {}
                Err(error) => self.report(&error),
            }
        }
        None
    }

    pub(crate) fn report(&self, error: &Error) {
        self.0.errors.report(error);
    }

    fn take(&self, attempt: AttemptId, most: u32) -> Option<Lease> {
        let mut counts = lock(&self.0.counts);
        let active = counts.active.entry(attempt).or_default();
        if *active >= most {
            return None;
        }

        *active += 1;
        Some(Lease {
            shared: Arc::clone(&self.0),
            attempt,
            open: false,
        })
    }

    pub(crate) fn queue(&self, route: &TableRoute) -> Result<Queued, Refusal> {
        let mut counts = lock(&self.0.counts);
        let waiting = counts.waiting.entry(route.id).or_default();
        if *waiting >= route.limits.max_waiting {
            return Err(Refusal::Busy);
        }

        *waiting += 1;
        Ok(Queued {
            shared: Arc::clone(&self.0),
            route: route.id,
        })
    }

    // The replicas in the order to try them: those with the fewest requests
    // first, after the one that a conversation belongs to. Those in the edge's
    // region come before both, and an update's share of requests before all.
    fn order(
        &self,
        upstream: &dyn Upstream,
        backends: Vec<Endpoint>,
        canary: Option<&Canary>,
        sticky: Option<&[u8]>,
    ) -> Vec<Endpoint> {
        let turn = publication::random_turn();
        let mut order = publication::ordered(backends, turn, None, |_| false);
        {
            let counts = lock(&self.0.counts);
            order.sort_by_key(|backend| counts.active.get(&backend.attempt).copied());
        }

        if let Some(value) = sticky
            && let Some(home) = order.iter().copied().max_by_key(|backend| {
                // Each replica draws a number for each conversation, so one that
                // goes takes only its own conversations with it.
                let mut hasher = DefaultHasher::new();
                (value, backend.attempt).hash(&mut hasher);
                (!upstream.is_far(backend.node), hasher.finish())
            })
        {
            order.sort_by_key(|backend| *backend != home);
        }

        order.sort_by_key(|backend| upstream.is_far(backend.node));

        if let Some(Canary { percent, backends }) = canary {
            let tried = publication::random_turn() % 100 < usize::from(*percent);
            order.sort_by_key(|backend| backends.contains(&backend.instance) != tried);
        }
        order
    }
}

pub(crate) fn destination(table: &Table, route: RouteId) -> Option<Destination> {
    table
        .routes
        .iter()
        .find(|known| known.id == route)
        .map(|known| known.to.clone())
}
