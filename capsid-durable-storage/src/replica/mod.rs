// How a shard's storage is kept on several workers, and why an acknowledged
// commit survives the loss of its owner's worker.
//
// - Replicas. The leader chooses each shard's replicas: the owner's worker
//   first, then up to two other live workers (enrolled, reachable, not
//   draining), keeping the replicas it had while they live, so that data
//   moves as little as possible. A replica that is lost is replaced, and the
//   new one catches up by copying. Every change of owner or replicas gives
//   the shard a new generation; until the new owner has copied the shard to
//   the new replicas, the route also names the replicas before the change,
//   `previous`. A cluster of one worker keeps one replica, and one of two
//   keeps two.
// - Acknowledgement. The owner's worker applies a commit to its own replica
//   and sends it to the others, and answers the guest only when a majority of
//   the shard's replicas (1 of 1, 2 of 2, 2 of 3) have applied and synced it,
//   its own among them. A replica applies a commit only at the shard's
//   generation in its own routes, which it then accepts, and never at an
//   older one than it accepted. The commit names the version it follows
//   (the generation that wrote the object, and its sequence); a replica whose
//   copy is another version answers that it is behind, and the sender copies
//   the object's whole file to it instead.
// - Claims. Before the owner's host reads or writes any object of a shard
//   at a new generation, the owner's worker claims the generation at a
//   majority of the replicas, and of `previous` when the route names it. A
//   claim raises each replica's accepted generation, so the old owner can
//   never again reach a majority. The claim's answers list each replica's
//   objects and versions; the owner's worker takes the newest version of
//   each object, copies it to itself and to every replica that answered
//   without it, and serves only once a majority of the replicas hold it.
//   When `previous` was named, the worker then tells the leader, which drops
//   `previous`, and serves only after its routes no longer name it.
// - Why nothing acknowledged is lost. A commit acknowledged at generation g
//   is on a majority of g's replicas. The claim of the next generation that
//   serves reaches a majority of the same replicas (they are the route's
//   replicas, or its `previous` while a change is unsettled), and two
//   majorities of one set share a replica. The claimant takes the newest
//   version it finds, which is the acknowledged commit or one made after it,
//   and copies it to a majority of its own replicas before it serves, so the
//   argument holds again at the next change. The claim also fences the old
//   owner: a majority no longer takes its generation, so none of its later
//   commits is acknowledged.
// - The old worker fences itself. A worker that has not reached its
//   controller for `OWNER_LEASE_MS` refuses its hosts' requests and
//   commits. The leader moves the shards of a worker that is out of contact
//   only after the lease and `FAILOVER_MARGIN_MS` have passed, and only when
//   a majority of the replicas (and of `previous`) are reachable; otherwise
//   the shard waits, with the reason in `capsid durable shards`. The lease
//   only shortens the time in which an old owner answers reads from what it
//   last held; the replicas' fence is what keeps writes safe.
// - What is not fenced. A side effect outside storage, such as a `fetch`,
//   can run twice. A failed commit resets the object; its outcome is
//   unknown, and whether it stays is decided by the next claim or commit.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use capsid_error::{Error, Result};
use capsid_model::{DurableClassId, NodeId};
use capsid_protocol::durable::Commit;
use serde::{Deserialize, Serialize};

use crate::shard::{Applied, Fence, ObjectFile, ShardStore, Version};

// One request from the owner's worker to a replica of one of its shards.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    // Accept the generation, and answer with every object and its version.
    Claim {
        class: DurableClassId,
        shard: u16,
        generation: u64,
    },

    // Apply a commit to the object whose version is `base`.
    Apply {
        base: Option<Version>,
        commit: Arc<Commit>,
    },

    // Take a whole copy of an object.
    Install {
        class: DurableClassId,
        shard: u16,
        generation: u64,
        name: String,
        copy: Arc<ObjectFile>,
    },

    // Send a whole copy of an object.
    Fetch {
        class: DurableClassId,
        shard: u16,
        generation: u64,
        name: String,
    },
}

impl Request {
    pub fn shard(&self) -> (DurableClassId, u16) {
        match self {
            Self::Claim { class, shard, .. }
            | Self::Install { class, shard, .. }
            | Self::Fetch { class, shard, .. } => (*class, *shard),
            Self::Apply { commit, .. } => (commit.class, commit.shard),
        }
    }

    pub fn generation(&self) -> u64 {
        match self {
            Self::Claim { generation, .. }
            | Self::Install { generation, .. }
            | Self::Fetch { generation, .. } => *generation,
            Self::Apply { commit, .. } => commit.generation,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    Claimed { objects: BTreeMap<String, Version> },

    Applied,

    // The replica holds another version of the object than the commit
    // follows.
    Behind,

    Installed,

    Fetched { copy: Option<ObjectFile> },

    // The replica accepted, or is routed at, a newer generation.
    Refused { generation: u64 },

    // The replica's routes are older than the request; it may take it once
    // they catch up.
    Stale { generation: u64 },
}

pub fn majority(replicas: usize) -> usize {
    replicas / 2 + 1
}

// Answers a request from worker `from` for a shard that this worker keeps,
// at `current`, the shard's generation in this worker's routes, whose owner
// is on `owner`.
pub fn serve(
    store: &mut ShardStore,
    current: u64,
    owner: Option<NodeId>,
    from: NodeId,
    request: &Request,
    limit_bytes: u64,
) -> Result<Reply> {
    let generation = request.generation();
    if generation == current && owner != Some(from) {
        return Err(Error::denied(format!(
            "worker {from} does not own the shard at generation {generation}"
        )));
    }

    match store.fence(generation, current)? {
        Fence::Accepted => {}
        Fence::Refused { generation } => return Ok(Reply::Refused { generation }),
        Fence::Stale { generation } => return Ok(Reply::Stale { generation }),
    }

    Ok(match request {
        Request::Claim { .. } => Reply::Claimed {
            objects: store.inventory()?,
        },
        Request::Apply { base, commit } => match store.apply(commit, *base, limit_bytes)? {
            Applied::Applied => Reply::Applied,
            Applied::Behind => Reply::Behind,
        },
        Request::Install { name, copy, .. } => {
            store.install(name, copy, limit_bytes)?;
            Reply::Installed
        }
        Request::Fetch { name, .. } => Reply::Fetched {
            copy: store.export(name)?,
        },
    })
}

// What the owner's worker does next for one commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Next {
    Wait,

    // Send the replica the object's whole file, since it is behind.
    Copy(NodeId),

    Done(Outcome),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Durable,

    // A newer generation took the shard.
    Fenced { generation: u64 },

    // Too few replicas took the commit.
    Short { held: usize, needed: usize },
}

impl Outcome {
    pub fn into_result(self, what: &str) -> Result<()> {
        match self {
            Self::Durable => Ok(()),
            Self::Fenced { generation } => Err(Error::conflict(format!(
                "{what} was refused: the shard moved to generation {generation}"
            ))),
            Self::Short { held, needed } => Err(Error::busy(format!(
                "{what} reached {held} of the {needed} replicas it needs"
            ))),
        }
    }
}

// One commit on its way to a shard's replicas: durable once a majority have
// it, the owner's worker among them.
#[derive(Debug)]
pub struct CommitRound {
    local: NodeId,

    replicas: Vec<NodeId>,

    holders: BTreeSet<NodeId>,

    pending: BTreeSet<NodeId>,

    refused: Option<u64>,

    done: bool,
}

impl CommitRound {
    pub fn new(local: NodeId, replicas: &[NodeId]) -> Self {
        Self {
            local,
            replicas: replicas.to_vec(),
            holders: BTreeSet::new(),
            pending: replicas.iter().copied().collect(),
            refused: None,
            done: false,
        }
    }

    // The replicas to send the commit to, this worker's first.
    pub fn targets(&self) -> Vec<NodeId> {
        let mut targets = vec![self.local];
        targets.extend(self.replicas.iter().filter(|node| **node != self.local));
        targets
    }

    // Takes a replica's answer, or `None` when it could not be reached. A
    // replica that is behind gets its copy even after the commit is durable.
    pub fn receive(&mut self, from: NodeId, reply: Option<&Reply>) -> Next {
        if !self.pending.contains(&from) {
            return Next::Wait;
        }

        match reply {
            Some(Reply::Applied | Reply::Installed) => {
                self.holders.insert(from);
                self.pending.remove(&from);
            }
            Some(Reply::Behind) if from != self.local => return Next::Copy(from),
            Some(Reply::Refused { generation }) => {
                self.refused = Some(self.refused.unwrap_or_default().max(*generation));
                self.pending.remove(&from);
            }
            _ => {
                self.pending.remove(&from);
            }
        }

        if self.done {
            return Next::Wait;
        }
        self.settle()
    }

    // Whether every replica answered or failed.
    pub fn finished(&self) -> bool {
        self.pending.is_empty()
    }

    fn settle(&mut self) -> Next {
        let needed = majority(self.replicas.len());
        let outcome = if self.holders.contains(&self.local) && self.holders.len() >= needed {
            Outcome::Durable
        } else if !self.pending.is_empty() {
            return Next::Wait;
        } else if let Some(generation) = self.refused {
            Outcome::Fenced { generation }
        } else {
            Outcome::Short {
                held: self.holders.len(),
                needed,
            }
        };
        self.done = true;
        Next::Done(outcome)
    }
}

// The newest version of one object among a claim's answers, and the
// replicas it must be copied to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Transfer {
    pub name: String,

    pub version: Version,

    // A replica that holds the version, this worker if it does.
    pub source: NodeId,

    // The replicas that answered without the version, this worker first if
    // it is one.
    pub targets: Vec<NodeId>,

    holders: BTreeSet<NodeId>,
}

impl Transfer {
    // Whether a majority of the replicas hold the version, this worker
    // among them, once the copies to `copied` were taken.
    pub fn durable(&self, local: NodeId, replicas: &[NodeId], copied: &BTreeSet<NodeId>) -> bool {
        let holding: BTreeSet<NodeId> = self
            .holders
            .union(copied)
            .copied()
            .filter(|node| replicas.contains(node))
            .collect();
        holding.contains(&local) && holding.len() >= majority(replicas.len())
    }
}

// A new owner's claim of a shard at its generation.
#[derive(Debug)]
pub struct ClaimRound {
    local: NodeId,

    replicas: Vec<NodeId>,

    previous: Vec<NodeId>,

    answers: BTreeMap<NodeId, BTreeMap<String, Version>>,

    pending: BTreeSet<NodeId>,

    refused: Option<u64>,
}

impl ClaimRound {
    pub fn new(local: NodeId, replicas: &[NodeId], previous: &[NodeId]) -> Self {
        let pending = replicas.iter().chain(previous).copied().collect();
        Self {
            local,
            replicas: replicas.to_vec(),
            previous: previous.to_vec(),
            answers: BTreeMap::new(),
            pending,
            refused: None,
        }
    }

    pub fn replicas(&self) -> &[NodeId] {
        &self.replicas
    }

    // Every replica and previous replica, this worker first.
    pub fn targets(&self) -> Vec<NodeId> {
        let mut targets = vec![self.local];
        targets.extend(self.pending.iter().filter(|node| **node != self.local));
        targets
    }

    pub fn receive(&mut self, from: NodeId, reply: Option<&Reply>) {
        if !self.pending.remove(&from) {
            return;
        }

        match reply {
            Some(Reply::Claimed { objects }) => {
                self.answers.insert(from, objects.clone());
            }
            Some(Reply::Refused { generation }) => {
                self.refused = Some(self.refused.unwrap_or_default().max(*generation));
            }
            _ => {}
        }
    }

    pub fn finished(&self) -> bool {
        self.pending.is_empty()
    }

    // Once every replica answered or failed: each object whose newest
    // version a majority of the replicas don't hold yet, with where to copy
    // it from and to. Fails when too few replicas answered, or this worker
    // is not one.
    pub fn plan(&self) -> Result<Vec<Transfer>> {
        if let Some(generation) = self.refused {
            return Err(Error::conflict(format!(
                "the claim was refused: the shard moved to generation {generation}"
            )));
        }

        let answered = |set: &[NodeId]| {
            set.iter()
                .filter(|node| self.answers.contains_key(node))
                .count()
        };
        for set in [&self.replicas, &self.previous] {
            let needed = majority(set.len());
            if !set.is_empty() && answered(set) < needed {
                return Err(Error::busy(format!(
                    "the claim reached {} of the {needed} replicas it needs",
                    answered(set)
                )));
            }
        }

        if !self.replicas.contains(&self.local) || !self.answers.contains_key(&self.local) {
            return Err(Error::conflict(
                "the owner's worker is not one of the shard's replicas",
            ));
        }

        let mut newest: BTreeMap<&str, Version> = BTreeMap::new();
        for objects in self.answers.values() {
            for (name, version) in objects {
                let entry = newest.entry(name).or_insert(*version);
                *entry = (*entry).max(*version);
            }
        }

        let mut transfers = Vec::new();
        for (name, version) in newest {
            let holds = |node: &NodeId| {
                self.answers.get(node).and_then(|objects| objects.get(name)) == Some(&version)
            };
            let holders: BTreeSet<NodeId> = self
                .answers
                .keys()
                .copied()
                .filter(|node| holds(node))
                .collect();
            let source = if holders.contains(&self.local) {
                self.local
            } else {
                let Some(source) = holders.first() else {
                    continue;
                };
                *source
            };
            let mut targets: Vec<NodeId> = self
                .replicas
                .iter()
                .copied()
                .filter(|node| self.answers.contains_key(node) && !holders.contains(node))
                .collect();
            targets.sort_by_key(|node| *node != self.local);
            if targets.is_empty() {
                continue;
            }

            transfers.push(Transfer {
                name: name.to_owned(),
                version,
                source,
                targets,
                holders,
            });
        }
        Ok(transfers)
    }
}

// The first line of an encoded request; a commit's encoding or a file's
// bytes follow it.
#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum RequestHeader {
    Claim {
        class: DurableClassId,
        shard: u16,
        generation: u64,
    },
    Apply {
        base: Option<Version>,
    },
    Install {
        class: DurableClassId,
        shard: u16,
        generation: u64,
        name: String,
        copy: CopyHeader,
    },
    Fetch {
        class: DurableClassId,
        shard: u16,
        generation: u64,
        name: String,
    },
}

// What describes a whole copy of an object; its bytes follow the header.
#[derive(Serialize, Deserialize)]
struct CopyHeader {
    version: Version,
    page_size: u32,
    key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    alarm: Option<u64>,
}

impl CopyHeader {
    fn of(copy: &ObjectFile) -> Self {
        Self {
            version: copy.version,
            page_size: copy.page_size,
            key: copy.key.clone(),
            alarm: copy.alarm,
        }
    }

    fn with(self, data: &[u8]) -> ObjectFile {
        ObjectFile {
            version: self.version,
            page_size: self.page_size,
            key: self.key,
            alarm: self.alarm,
            data: data.to_vec(),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ReplyHeader {
    // The objects follow as JSON, since a shard may hold many.
    Claimed,
    Applied,
    Behind,
    Installed,
    Fetched { copy: Option<CopyHeader> },
    Refused { generation: u64 },
    Stale { generation: u64 },
}

fn join(header: &impl Serialize, body: &[u8]) -> Result<Vec<u8>> {
    let mut encoded = serde_json::to_vec(header)?;
    encoded.push(b'\n');
    encoded.extend_from_slice(body);
    Ok(encoded)
}

fn split<T: for<'de> Deserialize<'de>>(encoded: &[u8]) -> Result<(T, &[u8])> {
    let newline = encoded
        .iter()
        .position(|byte| *byte == b'\n')
        .ok_or_else(|| Error::invalid("a replica message starts with a header line"))?;
    let header = serde_json::from_slice(&encoded[..newline])?;
    Ok((header, &encoded[newline + 1..]))
}

impl Request {
    pub fn encode(&self) -> Result<Vec<u8>> {
        match self {
            Self::Claim {
                class,
                shard,
                generation,
            } => join(
                &RequestHeader::Claim {
                    class: *class,
                    shard: *shard,
                    generation: *generation,
                },
                &[],
            ),
            Self::Apply { base, commit } => {
                join(&RequestHeader::Apply { base: *base }, &commit.encode()?)
            }
            Self::Install {
                class,
                shard,
                generation,
                name,
                copy,
            } => join(
                &RequestHeader::Install {
                    class: *class,
                    shard: *shard,
                    generation: *generation,
                    name: name.clone(),
                    copy: CopyHeader::of(copy),
                },
                &copy.data,
            ),
            Self::Fetch {
                class,
                shard,
                generation,
                name,
            } => join(
                &RequestHeader::Fetch {
                    class: *class,
                    shard: *shard,
                    generation: *generation,
                    name: name.clone(),
                },
                &[],
            ),
        }
    }

    pub fn decode(encoded: &[u8]) -> Result<Self> {
        let (header, body) = split(encoded)?;
        Ok(match header {
            RequestHeader::Claim {
                class,
                shard,
                generation,
            } => Self::Claim {
                class,
                shard,
                generation,
            },
            RequestHeader::Apply { base } => Self::Apply {
                base,
                commit: Arc::new(Commit::decode(body)?),
            },
            RequestHeader::Install {
                class,
                shard,
                generation,
                name,
                copy,
            } => Self::Install {
                class,
                shard,
                generation,
                name,
                copy: Arc::new(copy.with(body)),
            },
            RequestHeader::Fetch {
                class,
                shard,
                generation,
                name,
            } => Self::Fetch {
                class,
                shard,
                generation,
                name,
            },
        })
    }
}

impl Reply {
    pub fn encode(&self) -> Result<Vec<u8>> {
        match self {
            Self::Claimed { objects } => join(&ReplyHeader::Claimed, &serde_json::to_vec(objects)?),
            Self::Applied => join(&ReplyHeader::Applied, &[]),
            Self::Behind => join(&ReplyHeader::Behind, &[]),
            Self::Installed => join(&ReplyHeader::Installed, &[]),
            Self::Fetched { copy } => join(
                &ReplyHeader::Fetched {
                    copy: copy.as_ref().map(CopyHeader::of),
                },
                copy.as_ref().map_or(&[][..], |copy| &copy.data),
            ),
            Self::Refused { generation } => join(
                &ReplyHeader::Refused {
                    generation: *generation,
                },
                &[],
            ),
            Self::Stale { generation } => join(
                &ReplyHeader::Stale {
                    generation: *generation,
                },
                &[],
            ),
        }
    }

    pub fn decode(encoded: &[u8]) -> Result<Self> {
        let (header, body) = split(encoded)?;
        Ok(match header {
            ReplyHeader::Claimed => Self::Claimed {
                objects: serde_json::from_slice(body)?,
            },
            ReplyHeader::Applied => Self::Applied,
            ReplyHeader::Behind => Self::Behind,
            ReplyHeader::Installed => Self::Installed,
            ReplyHeader::Fetched { copy } => Self::Fetched {
                copy: copy.map(|copy| copy.with(body)),
            },
            ReplyHeader::Refused { generation } => Self::Refused { generation },
            ReplyHeader::Stale { generation } => Self::Stale { generation },
        })
    }
}

#[cfg(test)]
mod tests;
