use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

// How many connections of one kind are open now, counted by the guards that
// their threads hold, so that a panic can't leave one behind.
#[derive(Debug, Clone, Default)]
pub(crate) struct Connections(Arc<AtomicUsize>);

impl Connections {
    pub(crate) fn any(&self) -> bool {
        self.0.load(Ordering::Acquire) > 0
    }

    pub(crate) fn enter(&self) -> Entered {
        self.0.fetch_add(1, Ordering::AcqRel);
        Entered(self.clone())
    }

    // Counts one more unless `limit` are open already.
    pub(crate) fn enter_within(&self, limit: usize) -> Option<Entered> {
        let admitted = self.0.fetch_add(1, Ordering::AcqRel) < limit;
        let entered = Entered(self.clone());
        admitted.then_some(entered)
    }
}

pub(crate) struct Entered(Connections);

impl Drop for Entered {
    fn drop(&mut self) {
        self.0.0.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_only_open_connections_count() {
        let connections = Connections::default();
        assert!(!connections.any());
        let first = connections.enter();
        let second = connections.clone().enter();
        drop(first);
        assert!(connections.any());
        drop(second);
        assert!(!connections.any());
    }

    #[test]
    fn test_a_refused_connection_is_not_counted() {
        let connections = Connections::default();
        let first = connections.enter_within(1);
        assert!(first.is_some());
        assert!(connections.enter_within(1).is_none());
        drop(first);
        assert!(connections.enter_within(1).is_some());
        assert!(!connections.any());
    }
}
