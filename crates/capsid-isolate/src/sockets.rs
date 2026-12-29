// The WebSockets that objects accepted. The host keeps them, not the
// objects' instances, so a socket stays open while its object is evicted, and
// its next message wakes the object with a new instance, as workerd's
// hibernation manager does (`src/workerd/io/hibernation-manager.c++`).

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use capsid_core::{
    len_u64,
    sync::lock,
    units::{KIB, MIB, bytes_usize},
};
use capsid_protocol::DurableClassId;
use serde::Serialize;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch};

use crate::{conversion::to_u32, invocation::ObjectName};

// The header with which an object's 101 response names the socket it
// accepted; the server removes it before the response leaves.
pub(crate) const SOCKET_HEADER: &str = "x-capsid-socket";

// Sockets one host holds; each is a connection, and so a file descriptor, in
// the guest and on the worker.
const MAX_HOST_SOCKETS: usize = 65_536;

// The largest message a client may send, in one frame or several.
pub(crate) const MAX_MESSAGE_BYTES: usize = bytes_usize(MIB);

// The JSON a socket keeps for its object across evictions.
const MAX_ATTACHMENT_BYTES: usize = bytes_usize(16 * KIB);

pub(crate) const MAX_TAGS: usize = 10;

pub(crate) const MAX_TAG_BYTES: usize = 256;

// Messages a socket holds for a client that reads too slowly, and their
// bytes; past either the host closes it.
const MAX_QUEUED_MESSAGES: usize = 1024;

const MAX_QUEUED_BYTES: usize = bytes_usize(8 * MIB);

// How long an accepted socket waits for its client's upgrade to finish.
const ATTACH_TIMEOUT: Duration = Duration::from_secs(60);

// Close codes the host sends (RFC 6455, section 7.4.1).
pub(crate) const CLOSE_NORMAL: u16 = 1000;

const CLOSE_POLICY: u16 = 1008;

pub(crate) const CLOSE_ERROR: u16 = 1011;

pub(crate) const CLOSE_RESTART: u16 = 1012;

// What the host sends a client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Outgoing {
    Text(String),

    Binary(Vec<u8>),

    Close { code: u16, reason: String },
}

impl Outgoing {
    // The bytes of a message; a close frame counts for none.
    pub(crate) fn length(&self) -> usize {
        match self {
            Self::Text(text) => text.len(),
            Self::Binary(data) => data.len(),
            Self::Close { .. } => 0,
        }
    }
}

// A message on its way to the client, with its share of the bytes its socket
// may hold, which it gives back once the client has it.
pub(crate) struct Waiting {
    pub(crate) outgoing: Outgoing,

    pub(crate) room: OwnedSemaphorePermit,
}

// The code and reason with which the host closed a socket, which its writer
// sends last.
pub(crate) type Closing = Option<(u16, String)>;

// The client's side of an accepted socket, which the connection takes once
// the upgrade finishes.
pub(crate) struct Attached {
    pub(crate) outgoing: mpsc::Receiver<Waiting>,

    pub(crate) closing: watch::Receiver<Closing>,
}

// What an object gives a socket it accepts.
pub(crate) struct Accepted {
    pub(crate) tags: Vec<String>,

    pub(crate) attachment: Option<String>,
}

// A socket as its object sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct Described {
    pub(crate) id: String,

    pub(crate) tags: Vec<String>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) attachment: Option<String>,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum SocketError {
    #[error("{} already holds {}, its project's ceiling on sockets", .0.describe(), .1)]
    ObjectFull(ObjectName, u64),

    #[error("the script host already holds {MAX_HOST_SOCKETS} sockets")]
    HostFull,

    #[error("socket {0} is not one this durable accepted")]
    Unknown(u64),

    #[error("an attachment is at most {MAX_ATTACHMENT_BYTES} bytes of JSON")]
    Attachment,
}

struct Entry {
    class: DurableClassId,

    name: ObjectName,

    shard: u16,

    tags: Vec<String>,

    attachment: Option<String>,

    // Until the host closed the socket because its client reads too slowly.
    // The object doesn't see it from then on, and learns that it closed once
    // the connection has ended.
    sender: Option<mpsc::Sender<Waiting>>,

    // The bytes the socket may still queue.
    room: Arc<Semaphore>,

    // Until the connection takes it.
    receiver: Option<mpsc::Receiver<Waiting>>,

    closing: watch::Sender<Closing>,

    accepted: Instant,
}

impl Entry {
    fn describe(&self, id: u64) -> Described {
        Described {
            id: id.to_string(),
            tags: self.tags.clone(),
            attachment: self.attachment.clone(),
        }
    }

    fn is_open(&self) -> bool {
        self.sender.is_some()
    }

    // Has the writer send `code` and `reason` last, unless it was given others
    // before.
    fn close(&self, code: u16, reason: &str) {
        self.closing.send_if_modified(|closing| {
            let first = closing.is_none();
            closing.get_or_insert_with(|| (code, reason.to_owned()));
            first
        });
    }

    // Queues a message; false when the socket holds too many already.
    fn queue(&self, outgoing: Outgoing) -> bool {
        let Some(sender) = &self.sender else {
            return false;
        };
        to_u32(outgoing.length(), "message length")
            .ok()
            .and_then(|length| Arc::clone(&self.room).try_acquire_many_owned(length).ok())
            .is_some_and(|room| sender.try_send(Waiting { outgoing, room }).is_ok())
    }
}

#[derive(Default)]
struct Inner {
    next: u64,

    entries: HashMap<u64, Entry>,

    by_object: HashMap<ObjectName, BTreeSet<u64>>,
}

impl Inner {
    fn remove(&mut self, id: u64, code: u16, reason: &str) -> Option<Entry> {
        let entry = self.entries.remove(&id)?;
        if let Some(ids) = self.by_object.get_mut(&entry.name) {
            ids.remove(&id);
            if ids.is_empty() {
                self.by_object.remove(&entry.name);
            }
        }

        entry.close(code, reason);
        Some(entry)
    }
}

#[derive(Default)]
pub(crate) struct Sockets {
    inner: Mutex<Inner>,
}

impl Sockets {
    // Accepts a socket for `name`, whose shard is `shard` of `class`, while
    // it holds fewer than `limit`; its client attaches once the upgrade's
    // response leaves.
    pub(crate) fn accept(
        &self,
        class: DurableClassId,
        name: &ObjectName,
        shard: u16,
        limit: u64,
        accepted: Accepted,
    ) -> Result<u64, SocketError> {
        let Accepted { tags, attachment } = accepted;
        check_attachment(attachment.as_deref())?;
        let mut inner = lock(&self.inner);
        if inner.entries.len() >= MAX_HOST_SOCKETS {
            return Err(SocketError::HostFull);
        }

        if inner
            .by_object
            .get(name)
            .is_some_and(|ids| len_u64(ids.len()) >= limit)
        {
            return Err(SocketError::ObjectFull(name.clone(), limit));
        }

        inner.next += 1;
        let id = inner.next;
        let (sender, receiver) = mpsc::channel(MAX_QUEUED_MESSAGES);
        inner.entries.insert(
            id,
            Entry {
                class,
                name: name.clone(),
                shard,
                tags,
                attachment,
                sender: Some(sender),
                room: Arc::new(Semaphore::new(MAX_QUEUED_BYTES)),
                receiver: Some(receiver),
                closing: watch::Sender::default(),
                accepted: Instant::now(),
            },
        );
        inner.by_object.entry(name.clone()).or_default().insert(id);
        Ok(id)
    }

    // The client's side of socket `id`, which an upgrade of a request to the
    // object of `class` and `key` takes, once.
    pub(crate) fn attach(&self, id: u64, class: DurableClassId, key: &str) -> Option<Attached> {
        let mut inner = lock(&self.inner);
        let entry = inner.entries.get_mut(&id)?;
        if entry.class != class || entry.name.key != key {
            return None;
        }

        let outgoing = entry.receiver.take()?;
        Some(Attached {
            outgoing,
            closing: entry.closing.subscribe(),
        })
    }

    pub(crate) fn describe(&self, id: u64) -> Option<Described> {
        lock(&self.inner)
            .entries
            .get(&id)
            .filter(|entry| entry.is_open())
            .map(|entry| entry.describe(id))
    }

    // The sockets of `name`, those with `tag` when one is given, oldest
    // first.
    pub(crate) fn list(&self, name: &ObjectName, tag: Option<&str>) -> Vec<Described> {
        let inner = lock(&self.inner);
        let Some(ids) = inner.by_object.get(name) else {
            return Vec::new();
        };
        ids.iter()
            .filter_map(|id| inner.entries.get(id).map(|entry| (*id, entry)))
            .filter(|(_, entry)| entry.is_open())
            .filter(|(_, entry)| tag.is_none_or(|tag| entry.tags.iter().any(|held| held == tag)))
            .map(|(id, entry)| entry.describe(id))
            .collect()
    }

    // How many sockets the objects of each shard hold.
    pub(crate) fn per_shard(&self) -> BTreeMap<(DurableClassId, u16), u64> {
        let mut counts = BTreeMap::new();
        for entry in lock(&self.inner).entries.values() {
            *counts.entry((entry.class, entry.shard)).or_default() += 1;
        }
        counts
    }

    pub(crate) fn attachment(&self, name: &ObjectName, id: u64) -> Option<String> {
        lock(&self.inner)
            .entries
            .get(&id)
            .filter(|entry| entry.name == *name)
            .and_then(|entry| entry.attachment.clone())
    }

    pub(crate) fn set_attachment(
        &self,
        name: &ObjectName,
        id: u64,
        attachment: Option<String>,
    ) -> Result<(), SocketError> {
        check_attachment(attachment.as_deref())?;
        let mut inner = lock(&self.inner);
        let entry = inner
            .entries
            .get_mut(&id)
            .filter(|entry| entry.is_open() && entry.name == *name)
            .ok_or(SocketError::Unknown(id))?;
        entry.attachment = attachment;
        Ok(())
    }

    // Whether socket `id` is open and belongs to `name`.
    pub(crate) fn owns(&self, name: &ObjectName, id: u64) -> bool {
        lock(&self.inner)
            .entries
            .get(&id)
            .is_some_and(|entry| entry.is_open() && entry.name == *name)
    }

    // Sends a message the object's output gate released. A message to a
    // socket that closed meanwhile goes nowhere; one to a client that holds
    // too many unread closes its socket.
    pub(crate) fn send(&self, id: u64, outgoing: Outgoing) {
        let mut inner = lock(&self.inner);
        if let Outgoing::Close { code, reason } = &outgoing {
            if let Some(entry) = inner.remove(id, *code, reason) {
                entry.queue(outgoing);
            }
            return;
        }

        let Some(entry) = inner.entries.get_mut(&id) else {
            return;
        };
        if entry.is_open() && !entry.queue(outgoing) {
            entry.close(
                CLOSE_POLICY,
                "the client did not read the durable's messages",
            );
            entry.sender = None;
        }
    }

    // Forgets a socket whose client left, and returns it as its object saw
    // it, unless the host closed it first.
    pub(crate) fn left(&self, id: u64) -> Option<Described> {
        lock(&self.inner)
            .remove(id, CLOSE_NORMAL, "")
            .map(|entry| entry.describe(id))
    }

    // Closes every socket of `name`.
    pub(crate) fn close_object(&self, name: &ObjectName, code: u16, reason: &str) {
        let mut inner = lock(&self.inner);
        let ids: Vec<u64> = inner
            .by_object
            .get(name)
            .map_or_else(Vec::new, |ids| ids.iter().copied().collect());
        for id in ids {
            inner.remove(id, code, reason);
        }
    }

    // Closes the sockets whose class and shard `keep` does not take.
    pub(crate) fn close_shards(
        &self,
        keep: impl Fn(DurableClassId, u16) -> bool,
        code: u16,
        reason: &str,
    ) {
        let mut inner = lock(&self.inner);
        let ids: Vec<u64> = inner
            .entries
            .iter()
            .filter(|(_, entry)| !keep(entry.class, entry.shard))
            .map(|(id, _)| *id)
            .collect();
        for id in ids {
            inner.remove(id, code, reason);
        }
    }

    pub(crate) fn close_all(&self, code: u16, reason: &str) {
        self.close_shards(|_, _| false, code, reason);
    }

    // Forgets sockets whose client never finished its upgrade: the response
    // that accepted them failed or never left.
    pub(crate) fn sweep(&self, now: Instant) {
        let mut inner = lock(&self.inner);
        let stale: Vec<u64> = inner
            .entries
            .iter()
            .filter(|(_, entry)| {
                entry.receiver.is_some() && now.duration_since(entry.accepted) >= ATTACH_TIMEOUT
            })
            .map(|(id, _)| *id)
            .collect();
        for id in stale {
            inner.remove(id, CLOSE_ERROR, "the upgrade did not finish");
        }
    }
}

fn check_attachment(attachment: Option<&str>) -> Result<(), SocketError> {
    if attachment.is_some_and(|attachment| attachment.len() > MAX_ATTACHMENT_BYTES) {
        return Err(SocketError::Attachment);
    }

    Ok(())
}

// The ID a script sees, as the registry's number.
pub(crate) fn parse_id(id: &str) -> Option<u64> {
    id.parse().ok()
}
