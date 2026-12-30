use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::sync::Notify;

// The connections that run at a time, under a limit that changes while they
// do.
#[derive(Default)]
pub(crate) struct Places {
    taken: AtomicUsize,

    changed: Notify,
}

pub(crate) struct Place<'a>(&'a Places);

impl Places {
    pub(crate) async fn enter(&self, limit: impl Fn() -> usize) -> Place<'_> {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let limit = limit();
            if self
                .taken
                .try_update(Ordering::AcqRel, Ordering::Acquire, |taken| {
                    (taken < limit).then_some(taken + 1)
                })
                .is_ok()
            {
                return Place(self);
            }

            changed.await;
        }
    }

    // Lets those that wait look at the limit again.
    pub(crate) fn recount(&self) {
        self.changed.notify_waiters();
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        self.0.taken.fetch_sub(1, Ordering::AcqRel);
        self.0.changed.notify_waiters();
    }
}
