use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_core::sync::lock;
use tokio::time::{self, Instant};

// Ends a request when neither side has sent anything for a while, or when it
// has taken as long as it may.
#[derive(Clone)]
pub(crate) struct Clock {
    idle: Duration,

    deadline: Option<Instant>,

    last: Arc<Mutex<Instant>>,
}

impl Clock {
    pub(crate) fn start(idle: Duration, whole: Option<Duration>) -> Self {
        let now = Instant::now();
        Self {
            idle,
            deadline: whole.map(|whole| now + whole),
            last: Arc::new(Mutex::new(now)),
        }
    }

    pub(crate) fn touch(&self) {
        *lock(&self.last) = Instant::now();
    }

    fn ends(&self) -> Instant {
        let idle = *lock(&self.last) + self.idle;
        self.deadline.map_or(idle, |deadline| deadline.min(idle))
    }

    pub(crate) fn expired(&self) -> bool {
        Instant::now() >= self.ends()
    }

    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    pub(crate) async fn run_out(&self) {
        while !self.expired() {
            time::sleep_until(self.ends()).await;
        }
    }
}
