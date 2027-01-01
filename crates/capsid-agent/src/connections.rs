use std::sync::{Arc, Condvar, Mutex, PoisonError};

use capsid_core::sync::lock;

// How many connections of one kind are open now, counted by the guards that
// their threads hold, so that a panic can't leave one behind.
#[derive(Debug, Clone, Default)]
pub(crate) struct Connections(Arc<Count>);

#[derive(Debug, Default)]
struct Count {
    open: Mutex<usize>,

    left: Condvar,
}

impl Connections {
    pub(crate) fn any(&self) -> bool {
        *lock(&self.0.open) > 0
    }

    pub(crate) fn enter(&self) -> Entered {
        *lock(&self.0.open) += 1;
        Entered(self.clone())
    }

    // Counts one more once fewer than `limit` are open.
    pub(crate) fn enter_within(&self, limit: usize) -> Entered {
        let mut open = self
            .0
            .left
            .wait_while(lock(&self.0.open), |open| *open >= limit)
            .unwrap_or_else(PoisonError::into_inner);
        *open += 1;
        drop(open);
        Entered(self.clone())
    }
}

pub(crate) struct Entered(Connections);

impl Drop for Entered {
    fn drop(&mut self) {
        *lock(&self.0.0.open) -= 1;
        self.0.0.left.notify_one();
    }
}
