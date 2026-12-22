use std::{
    any::Any,
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
};

use capsid_core::{len_u64, sync::lock};
use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, CallId,
    function::{MAX_STREAM_BYTES, Written},
};
use tokio::{
    sync::watch,
    time::{Instant, timeout_at},
};

// What the calls of one sandbox hold together.
const MAX_ATTEMPT_BYTES: usize = 4 * MAX_STREAM_BYTES;

// The part of a call's output that its reader hasn't confirmed yet.
struct Buffer {
    // The place of the first byte that is still here.
    start: u64,

    bytes: Vec<u8>,

    ended: bool,

    // Goes when the attempt is served no longer.
    owner: Weak<dyn Any + Send + Sync>,
}

impl Buffer {
    fn end(&self) -> u64 {
        self.start + len_u64(self.bytes.len())
    }

    // The index of a place in the stream.
    fn index(&self, offset: u64) -> Option<usize> {
        let index = usize::try_from(offset.checked_sub(self.start)?).ok()?;
        (index <= self.bytes.len()).then_some(index)
    }
}

type Buffers = BTreeMap<(AttemptId, CallId), Buffer>;

// The streams of the calls that run on this worker, between the sandbox that
// writes one and the caller that reads it.
#[derive(Clone)]
pub struct Streams {
    buffers: Arc<Mutex<Buffers>>,

    changed: watch::Sender<()>,
}

impl Default for Streams {
    fn default() -> Self {
        Self {
            buffers: Arc::default(),
            changed: watch::Sender::new(()),
        }
    }
}

impl Streams {
    // Adds `data` at `offset` once there is room, which slows a sandbox whose
    // reader is behind. The end of a stream waits until the reader has it all.
    // Sending the same part again changes nothing.
    pub(crate) async fn write(
        &self,
        owner: &Arc<impl Any + Send + Sync>,
        key: (AttemptId, CallId),
        offset: u64,
        data: &[u8],
        ends: bool,
        deadline: Instant,
    ) -> Result<Written> {
        let mut changes = self.changed.subscribe();
        loop {
            changes.borrow_and_update();
            let written = {
                let mut buffers = lock(&self.buffers);
                buffers.retain(|_, buffer| buffer.owner.strong_count() > 0);
                let held: usize = buffers
                    .iter()
                    .filter(|((attempt, _), _)| *attempt == key.0)
                    .map(|(_, buffer)| buffer.bytes.len())
                    .sum();
                let buffer = buffers.entry(key).or_insert_with(|| Buffer {
                    start: 0,
                    bytes: Vec::new(),
                    ended: false,
                    owner: Arc::downgrade(owner) as Weak<dyn Any + Send + Sync>,
                });
                let last = offset + len_u64(data.len());
                if offset > buffer.end() || buffer.ended && last > buffer.end() {
                    return Err(Error::invalid(format!(
                        "the stream goes on at {}",
                        buffer.end()
                    )));
                }

                let fits = buffer.bytes.is_empty()
                    || buffer.bytes.len() + data.len() <= MAX_STREAM_BYTES
                        && held + data.len() <= MAX_ATTEMPT_BYTES;
                if last > buffer.end() && fits {
                    let known = data.len() - usize::try_from(last - buffer.end()).unwrap_or(0);
                    buffer.bytes.extend_from_slice(&data[known..]);
                    self.changed.send_replace(());
                }

                let complete = last <= buffer.end();
                if complete && ends && !buffer.ended {
                    buffer.ended = true;
                    self.changed.send_replace(());
                }

                Written {
                    offset: buffer.end(),
                    done: complete && (!ends || buffer.bytes.is_empty()),
                }
            };
            if written.done || timeout_at(deadline, changes.changed()).await.is_err() {
                return Ok(written);
            }
        }
    }

    // What follows `offset`. Asking for it confirms what came before. It returns
    // nothing when the stream ends, or goes because its call ended.
    pub async fn read(
        &self,
        key: (AttemptId, CallId),
        offset: u64,
        deadline: Instant,
    ) -> Result<Vec<u8>> {
        let mut changes = self.changed.subscribe();
        let mut found = false;
        loop {
            changes.borrow_and_update();
            if let Some(buffer) = lock(&self.buffers).get_mut(&key) {
                found = true;
                let Some(index) = buffer.index(offset) else {
                    return Err(Error::conflict(format!(
                        "the stream is here from {} to {}; someone else may have read it",
                        buffer.start,
                        buffer.end()
                    )));
                };
                if index > 0 {
                    buffer.bytes.drain(..index);
                    buffer.start = offset;
                    self.changed.send_replace(());
                }

                if !buffer.bytes.is_empty() || buffer.ended {
                    return Ok(buffer.bytes.clone());
                }
            } else if found {
                return Ok(Vec::new());
            }

            if timeout_at(deadline, changes.changed()).await.is_err() {
                return Ok(Vec::new());
            }
        }
    }

    pub(crate) fn remove(&self, key: (AttemptId, CallId)) {
        lock(&self.buffers).remove(&key);
        self.changed.send_replace(());
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use capsid_core::testing::Result;

    use super::*;

    const SHORT_TIMEOUT: Duration = Duration::from_millis(20);

    fn soon() -> Instant {
        Instant::now() + SHORT_TIMEOUT
    }

    #[tokio::test]
    async fn test_a_reader_goes_on_where_it_was_and_confirms_what_it_has() -> Result {
        let (streams, owner) = (Streams::default(), Arc::new(()));
        let key = (AttemptId::new(), CallId::new());
        streams.write(&owner, key, 0, b"one", false, soon()).await?;
        // A part that was sent twice is there once.
        let again = streams.write(&owner, key, 0, b"one", false, soon()).await?;
        assert!(again.done && again.offset == 3);
        assert_eq!(streams.read(key, 0, soon()).await?, b"one");
        assert_eq!(streams.read(key, 0, soon()).await?, b"one");
        assert!(
            streams
                .write(&owner, key, 9, b"gap", false, soon())
                .await
                .is_err()
        );

        let end = streams.write(&owner, key, 3, b"two", true, soon()).await?;
        assert!(!end.done);
        assert_eq!(streams.read(key, 3, soon()).await?, b"two");
        assert!(streams.read(key, 0, soon()).await.is_err());
        assert_eq!(streams.read(key, 6, soon()).await?, b"");
        let end = streams.write(&owner, key, 3, b"two", true, soon()).await?;
        assert!(end.done);
        Ok(())
    }

    #[tokio::test]
    async fn test_a_slow_reader_holds_back_the_writer() -> Result {
        let (streams, owner) = (Streams::default(), Arc::new(()));
        let key = (AttemptId::new(), CallId::new());
        let full = vec![1; MAX_STREAM_BYTES];
        streams.write(&owner, key, 0, &full, false, soon()).await?;
        let offset = len_u64(full.len());
        let held = streams
            .write(&owner, key, offset, b"x", false, soon())
            .await?;
        assert!(!held.done && held.offset == offset);

        let (writer, kept) = (streams.clone(), Arc::clone(&owner));
        let waiting = tokio::spawn(async move {
            let deadline = Instant::now() + Duration::from_secs(10);
            writer
                .write(&kept, key, offset, b"x", false, deadline)
                .await
        });
        streams.read(key, 1, soon()).await?;
        assert!(waiting.await??.done);
        Ok(())
    }

    #[tokio::test]
    async fn test_streams_go_with_their_sandbox() -> Result {
        let streams = Streams::default();
        let (gone, kept) = (Arc::new(()), Arc::new(()));
        let first = (AttemptId::new(), CallId::new());
        let second = (AttemptId::new(), CallId::new());
        streams.write(&gone, first, 0, b"a", false, soon()).await?;
        drop(gone);
        streams.write(&kept, second, 0, b"b", false, soon()).await?;
        assert_eq!(lock(&streams.buffers).len(), 1);
        Ok(())
    }
}
