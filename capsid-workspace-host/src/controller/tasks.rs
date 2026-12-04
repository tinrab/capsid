use std::collections::BTreeMap;

use capsid_error::{Error, Result};
use capsid_host::with_deadline;
use tokio::{runtime::Handle, sync::oneshot, task::JoinHandle};

use crate::controller::RESPONSE_TIMEOUT;

struct Pending<W, T> {
    work: W,
    result: oneshot::Receiver<Result<T>>,
    task: JoinHandle<()>,
}

// The storage and guest calls a controller has in flight, one per key, each
// bounded by `RESPONSE_TIMEOUT`, and the round-robin position for the next poll.
pub(crate) struct Tasks<K, W, T> {
    handle: Handle,
    pending: BTreeMap<K, Pending<W, T>>,
    cursor: usize,
}

impl<K: Ord + Copy, W, T: Send + 'static> Tasks<K, W, T> {
    pub(crate) fn new(handle: Handle) -> Self {
        Self {
            handle,
            pending: BTreeMap::new(),
            cursor: 0,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.pending.len()
    }

    pub(crate) fn contains(&self, key: &K) -> bool {
        self.pending.contains_key(key)
    }

    pub(crate) fn works(&self) -> impl Iterator<Item = &W> {
        self.pending.values().map(|pending| &pending.work)
    }

    // Where this poll's round starts among `len` records.
    pub(crate) fn first(&self, len: usize) -> usize {
        self.cursor % len
    }

    // The next poll starts after the record that last got a task.
    pub(crate) fn advance(&mut self, position: usize) {
        self.cursor = position + 1;
    }

    pub(crate) fn spawn<F>(&mut self, key: K, work: W, what: &'static str, future: F)
    where
        F: Future<Output = Result<T>> + Send + 'static,
    {
        let (reply, result) = oneshot::channel();
        let task = self.handle.spawn(async move {
            let result = with_deadline(RESPONSE_TIMEOUT, what, future)
                .await
                .map_err(Error::from)
                .and_then(|value| value);
            let _ = reply.send(result);
        });
        self.pending.insert(key, Pending { work, result, task });
    }

    pub(crate) fn finished(&mut self) -> Vec<(K, W, Result<T>)> {
        let keys: Vec<_> = self
            .pending
            .iter()
            .filter_map(|(key, pending)| pending.task.is_finished().then_some(*key))
            .collect();
        let mut finished = Vec::with_capacity(keys.len());
        for key in keys {
            let Some(mut pending) = self.pending.remove(&key) else {
                continue;
            };
            let result = pending
                .result
                .try_recv()
                .map_err(|error| Error::internal("workspace task ended").with_source(error))
                .and_then(|value| value);
            // The task has already ended; cancelling its handle cannot detach I/O.
            pending.task.abort();
            finished.push((key, pending.work, result));
        }
        finished
    }
}

impl<K, W, T> Drop for Tasks<K, W, T> {
    fn drop(&mut self) {
        for pending in self.pending.values() {
            pending.task.abort();
        }
    }
}
