use std::{
    collections::HashMap,
    hash::Hash,
    sync::{Arc, Mutex},
};

use crate::sync::lock;

// How many places each holder has taken, at most a limit for one of them.
#[derive(Debug)]
pub struct Places<K: Eq + Hash>(Arc<Mutex<HashMap<K, usize>>>);

// A holder's place, given back when it is dropped.
#[derive(Debug)]
pub struct Place<K: Eq + Hash> {
    places: Places<K>,

    holder: K,
}

impl<K: Eq + Hash> Default for Places<K> {
    fn default() -> Self {
        Self(Arc::default())
    }
}

impl<K: Eq + Hash> Clone for Places<K> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<K: Eq + Hash + Clone> Places<K> {
    // A place for `holder`, or `None` if it has `limit` of them.
    pub fn take(&self, holder: K, limit: usize) -> Option<Place<K>> {
        let mut taken = lock(&self.0);
        let count = taken.get(&holder).copied().unwrap_or(0);
        if count >= limit {
            return None;
        }

        taken.insert(holder.clone(), count + 1);
        Some(Place {
            places: self.clone(),
            holder,
        })
    }
}

impl<K: Eq + Hash> Drop for Place<K> {
    fn drop(&mut self) {
        let mut taken = lock(&self.places.0);
        if let Some(count) = taken.get_mut(&self.holder) {
            *count -= 1;
            if *count == 0 {
                taken.remove(&self.holder);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_holder_at_its_limit_leaves_places_to_others() {
        let places = Places::default();
        let held = places.take("one", 1);
        assert!(held.is_some());
        assert!(places.take("one", 1).is_none());
        assert!(places.take("two", 1).is_some());
        drop(held);
        assert!(places.take("one", 1).is_some());
    }
}
