use std::{
    collections::BTreeMap,
    mem,
    sync::{Arc, Mutex},
};

use capsid_core::sync::lock;
use capsid_error::Result;

enum State<S> {
    Closed,

    Open(S),

    // The worker no longer keeps the replica; the slot stays, so that a
    // request already past the routes finds it gone instead of opening its
    // files again.
    Removed,
}

// The place of one replica's store, locked while a request uses it.
pub struct Slot<S>(Mutex<State<S>>);

impl<S: Clone> Slot<S> {
    // The store, if it is open and nothing uses the slot right now.
    pub fn opened(&self) -> Option<S> {
        match &*self.0.try_lock().ok()? {
            State::Open(store) => Some(store.clone()),
            _ => None,
        }
    }
}

impl<S> Slot<S> {
    // Runs `work` on the store, which `open` opens on its first use; none
    // once the worker no longer keeps the replica.
    pub fn with<T>(
        &self,
        open: impl FnOnce() -> Result<S>,
        work: impl FnOnce(&mut S) -> Result<T>,
    ) -> Result<Option<T>> {
        let mut state = lock(&self.0);
        if matches!(*state, State::Closed) {
            *state = State::Open(open()?);
        }

        match &mut *state {
            State::Open(store) => work(store).map(Some),
            _ => Ok(None),
        }
    }
}

// The stores a worker has open, one slot for each replica it was asked for.
pub struct Slots<K, S>(Mutex<BTreeMap<K, Arc<Slot<S>>>>);

impl<K, S> Default for Slots<K, S> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

impl<K: Copy + Ord, S> Slots<K, S> {
    // The slot of a replica that the routes name. The caller holds the lock
    // on its routes from the check to here, and `keep` runs under it too, or
    // the slot of a replica that has just left would be a new one.
    pub fn slot(&self, key: K) -> Arc<Slot<S>> {
        Arc::clone(
            lock(&self.0)
                .entry(key)
                .or_insert_with(|| Arc::new(Slot(Mutex::new(State::Closed)))),
        )
    }

    // Closes the stores that `kept` doesn't name, each once the request that
    // uses it is done, and answers them. Their files may then be deleted.
    pub fn keep(&self, kept: impl Fn(&K) -> bool) -> Vec<(K, S)> {
        let slots: Vec<(K, Arc<Slot<S>>)> = lock(&self.0)
            .iter()
            .map(|(key, slot)| (*key, Arc::clone(slot)))
            .collect();
        let mut removed = Vec::new();
        for (key, slot) in slots {
            let mut state = lock(&slot.0);
            if kept(&key) {
                if matches!(*state, State::Removed) {
                    *state = State::Closed;
                }
            } else if let State::Open(store) = mem::replace(&mut *state, State::Removed) {
                removed.push((key, store));
            }
        }
        removed
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_request_past_the_routes_finds_a_removed_store_gone() -> Result {
        let slots: Slots<u8, u32> = Slots::default();
        let (kept, left) = (slots.slot(1), slots.slot(2));
        assert_eq!(kept.with(|| Ok(10), |store| Ok(*store))?, Some(10));
        assert_eq!(left.with(|| Ok(20), |store| Ok(*store))?, Some(20));

        assert_eq!(slots.keep(|key| *key == 1), [(2, 20)]);
        assert_eq!(kept.with(|| Ok(11), |store| Ok(*store))?, Some(10));
        assert_eq!(left.with(|| Ok(21), |store| Ok(*store))?, None);

        // It returns, and opens again.
        assert_eq!(slots.keep(|_| true), [] as [(u8, u32); 0]);
        assert_eq!(left.with(|| Ok(22), |store| Ok(*store))?, Some(22));
        Ok(())
    }
}
