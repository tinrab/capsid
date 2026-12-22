use std::{collections::BTreeMap, time::Instant};

use capsid_error::{Error, Result};
use capsid_host::with_deadline;
use futures_util::FutureExt as _;
use tokio::{runtime::Handle, task::JoinHandle};

use crate::controller::RESPONSE_TIMEOUT;

struct Pending<W, T> {
    work: W,

    task: JoinHandle<Result<T>>,
}

// The storage and guest calls a controller has in flight, one per key, each
// bounded by `RESPONSE_TIMEOUT`, when each key may have its next one, and the
// round-robin position for the next poll.
pub(crate) struct Tasks<K, W, T> {
    handle: Handle,

    pending: BTreeMap<K, Pending<W, T>>,

    delays: BTreeMap<K, Instant>,

    cursor: usize,
}

impl<K: Ord + Copy, W, T: Send + 'static> Tasks<K, W, T> {
    pub(crate) fn new(handle: Handle) -> Self {
        Self {
            handle,
            pending: BTreeMap::new(),
            delays: BTreeMap::new(),
            cursor: 0,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.pending.len()
    }

    pub(crate) fn works(&self) -> impl Iterator<Item = &W> {
        self.pending.values().map(|pending| &pending.work)
    }

    // The positions of `len` records in the order this poll takes them.
    pub(crate) fn round(&self, len: usize) -> impl Iterator<Item = usize> + Clone + use<K, W, T> {
        let cursor = self.cursor;
        (0..len).map(move |index| (cursor + index) % len)
    }

    // The next poll starts after the record that last got a task.
    pub(crate) fn advance(&mut self, position: usize) {
        self.cursor = position + 1;
    }

    // Whether `key` has no call in flight and its delay has passed.
    pub(crate) fn ready(&self, key: &K, now: Instant) -> bool {
        !self.pending.contains_key(key) && self.delays.get(key).is_none_or(|until| now >= *until)
    }

    pub(crate) fn delay(&mut self, key: K, until: Instant) {
        self.delays.insert(key, until);
    }

    pub(crate) fn end_delay(&mut self, key: &K) {
        self.delays.remove(key);
    }

    // Forgets the delays of the keys that `keep` refuses.
    pub(crate) fn retain(&mut self, keep: impl Fn(&K) -> bool) {
        self.delays.retain(|key, _| keep(key));
    }

    pub(crate) fn spawn<F>(&mut self, key: K, work: W, what: &'static str, future: F)
    where
        F: Future<Output = Result<T>> + Send + 'static,
    {
        let task = self
            .handle
            .spawn(async move { with_deadline(RESPONSE_TIMEOUT, what, future).await? });
        self.pending.insert(key, Pending { work, task });
    }

    pub(crate) fn finished(&mut self) -> Vec<(K, W, Result<T>)> {
        let mut results = Vec::new();
        for (key, pending) in &mut self.pending {
            if let Some(joined) = (&mut pending.task).now_or_never() {
                results.push((*key, joined.map_err(Error::from).and_then(|result| result)));
            }
        }
        results
            .into_iter()
            .filter_map(|(key, result)| Some((key, self.pending.remove(&key)?.work, result)))
            .collect()
    }
}

impl<K, W, T> Drop for Tasks<K, W, T> {
    fn drop(&mut self) {
        for pending in self.pending.values() {
            pending.task.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use capsid_core::testing::Result;
    use tokio::task;

    use super::*;

    #[tokio::test]
    async fn test_a_key_waits_for_its_call_and_then_its_delay() -> Result {
        let mut tasks = Tasks::<u8, &str, u8>::new(Handle::current());
        let now = Instant::now();
        tasks.spawn(1, "work", "test call", async { Ok(7) });
        assert!(!tasks.ready(&1, now));
        let finished = loop {
            let finished = tasks.finished();
            if !finished.is_empty() {
                break finished;
            }

            task::yield_now().await;
        };
        assert!(matches!(finished[..], [(1, "work", Ok(7))]));
        assert!(tasks.ready(&1, now));

        let until = now + Duration::from_secs(1);
        tasks.delay(1, until);
        assert!(!tasks.ready(&1, now));
        assert!(tasks.ready(&1, until));
        tasks.retain(|_| false);
        assert!(tasks.ready(&1, now));
        Ok(())
    }

    #[tokio::test]
    async fn test_a_round_starts_after_the_record_that_last_got_a_task() {
        let mut tasks = Tasks::<u8, (), ()>::new(Handle::current());
        assert_eq!(tasks.round(0).count(), 0);
        tasks.advance(1);
        assert_eq!(tasks.round(3).collect::<Vec<_>>(), [2, 0, 1]);
    }
}
