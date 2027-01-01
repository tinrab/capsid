use std::{sync::Arc, time::Duration};

use capsid_model::{
    RouteId,
    edge::{Destination, Replicas, Table, TableRoute},
};
use tokio::{
    sync::watch,
    time::{self, Instant},
};

use crate::{screens::Screen, upstream::Upstream};

// A slot at a replica may become free through another edge, which this one
// can't see.
pub(crate) const RETRY_INTERVAL: Duration = Duration::from_millis(100);

// The attempts of one request to reach what its route leads to, which may
// change until one succeeds.
pub(crate) struct Attempts {
    table: watch::Receiver<Arc<Table>>,

    route: RouteId,

    until: Instant,
}

impl Attempts {
    pub(crate) fn start(
        upstream: &dyn Upstream,
        route: &TableRoute,
        patience: Duration,
        deadline: Option<Instant>,
    ) -> Self {
        let until = Instant::now() + patience;
        Self {
            table: upstream.table(),
            route: route.id,
            until: deadline.map_or(until, |deadline| deadline.min(until)),
        }
    }

    // `None` once the route is gone.
    pub(crate) fn destination(&mut self) -> Option<Destination> {
        self.table
            .borrow_and_update()
            .routes
            .iter()
            .find(|known| known.id == self.route)
            .map(|known| known.to.clone())
    }

    // What takes the requests now: the service or the sandbox that the route
    // leads to, or the one whose screen it is.
    pub(crate) fn replicas(&mut self, screen: Option<&Screen>) -> Option<Replicas> {
        match (self.destination()?, screen) {
            (Destination::Replicas { replicas, .. }, None) => Some(replicas),
            (Destination::Screens { mut sandboxes }, Some(screen)) => sandboxes
                .remove(screen.name())
                .filter(|shown| screen.is(shown))
                .map(|shown| Replicas {
                    port: screen.port(),
                    ..shown.replicas
                }),
            _ => None,
        }
    }

    // Returns when another attempt could succeed; `false` once the request has
    // waited long enough.
    pub(crate) async fn another(&mut self) -> bool {
        tokio::select! {
            _ = self.table.changed() => true,
            () = time::sleep(RETRY_INTERVAL) => true,
            () = time::sleep_until(self.until) => false,
        }
    }
}
