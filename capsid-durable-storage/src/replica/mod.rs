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
//   each object, stamps it with the claim's generation (same content and
//   sequence), copies it to itself and to every replica that answered
//   without the stamped version, and serves only once a majority of the
//   replicas hold it.
// - Why the stamp. Without it, a version that a generation never
//   acknowledged, left on one replica, could be copied and served by a later
//   claim and then lose to a version an intermediate generation left on
//   another replica, since versions order by generation first. Stamped, the
//   served version outranks every version of the generations before the
//   claim (`wip/repro/log_rule.py` checks both).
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
// - Key-fenced shards. The keys of an image class run in sandboxes of their
//   own, on any worker, so no one owner writes a shard. Each object is then
//   fenced by its key's generation, which the leader raises whenever the
//   key gets a new sandbox, and versions order by it. Before a sandbox
//   reads its object, its worker claims the object at the key's generation
//   at a majority of the replicas, which then refuse that object's commits
//   at an older generation, and copies the newest version to a majority, as
//   a shard's claim does for every object. Its commits go from its worker to
//   every replica and are durable at a majority; its worker need not be one
//   of them. The shard's generation still changes with its replicas and
//   fences commits made under an older replica set; its first replica, the
//   keeper, claims the whole shard at the new generation and copies it to
//   the new replicas, as an owner does, before the leader drops `previous`
//   and sandboxes commit again. The argument above holds per object: two
//   majorities of one replica set meet, and a new sandbox's claim sees every
//   commit its predecessor's majority acknowledged.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use capsid_error::{Error, Result};
use capsid_model::{DurableClassId, NodeId, private_network::Fencing};
use capsid_protocol::durable::Commit;
use serde::{Deserialize, Serialize};

use crate::shard::{Applied, Fence, ObjectFile, ShardStore, Version, object_name};

// One request from the owner's worker to a replica of one of its shards,
// or, for a key-fenced shard, from the worker of a key's sandbox or the
// shard's keeper.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    // Accept the generation, and answer with every object and its version;
    // or, with `object`, accept the key's generation for its object and
    // answer with that object's version.
    Claim {
        class: DurableClassId,
        shard: u16,
        generation: u64,
        object: Option<ObjectClaim>,
    },

    // Apply a commit, at the shard's `generation`, to the object whose
    // version is `base`.
    Apply {
        generation: u64,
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
    pub(crate) fn shard(&self) -> (DurableClassId, u16) {
        match self {
            Self::Claim { class, shard, .. }
            | Self::Install { class, shard, .. }
            | Self::Fetch { class, shard, .. } => (*class, *shard),
            Self::Apply { commit, .. } => (commit.class, commit.shard),
        }
    }

    pub(crate) fn generation(&self) -> u64 {
        match self {
            Self::Claim { generation, .. }
            | Self::Apply { generation, .. }
            | Self::Install { generation, .. }
            | Self::Fetch { generation, .. } => *generation,
        }
    }
}

// The key whose object a key's sandbox claims, at the key's generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectClaim {
    pub key: String,

    pub generation: u64,
}

// What a replica's own routes say of a shard: its generation, the worker
// that may claim the whole shard at it, and how its writers are fenced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Routed {
    pub(crate) generation: u64,

    pub(crate) keeper: Option<NodeId>,

    pub(crate) fencing: Fencing,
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

pub(crate) fn majority(replicas: usize) -> usize {
    replicas / 2 + 1
}

// Answers a request from worker `from` for a shard that this worker keeps,
// as this worker's routes describe it.
//
// A shard fenced by its owner takes every request at its current generation
// only from the owner's worker. A key-fenced shard takes commits, copies,
// and claims of one object from any worker, since each key's sandbox writes
// from its own; each object then refuses a writer at an older generation of
// its key than it accepted. Only the whole-shard claim that copies the
// shard to new replicas is the keeper's.
pub(crate) fn serve(
    store: &mut ShardStore,
    routed: Routed,
    from: NodeId,
    request: &Request,
    limit_bytes: u64,
) -> Result<Reply> {
    let generation = request.generation();
    let whole = matches!(request, Request::Claim { object: None, .. });
    let kept = routed.fencing == Fencing::Shard || whole;
    if generation == routed.generation && kept && routed.keeper != Some(from) {
        return Err(Error::denied(format!(
            "worker {from} does not own the shard at generation {generation}"
        )));
    }

    match store.fence(generation, routed.generation)? {
        Fence::Accepted => {}
        Fence::Refused { generation } => return Ok(Reply::Refused { generation }),
        Fence::Stale { generation } => return Ok(Reply::Stale { generation }),
    }

    Ok(match request {
        Request::Claim { object: None, .. } => Reply::Claimed {
            objects: store.inventory()?,
        },
        Request::Claim {
            object: Some(object),
            ..
        } => {
            if routed.fencing != Fencing::Key {
                return Err(Error::invalid(
                    "only a key-fenced shard takes a claim of one object",
                ));
            }

            let name = object_name(&object.key);
            if let Some(newer) = store.fence_key(&name, object.generation)? {
                return Ok(Reply::Refused { generation: newer });
            }

            Reply::Claimed {
                objects: store
                    .version(&name)?
                    .map(|version| (name, version))
                    .into_iter()
                    .collect(),
            }
        }
        Request::Apply {
            generation,
            base,
            commit,
        } => {
            match routed.fencing {
                Fencing::Shard if commit.generation != *generation => {
                    return Err(Error::invalid(format!(
                        "a commit of generation {} came at the shard's generation {generation}",
                        commit.generation
                    )));
                }
                Fencing::Shard => {}
                Fencing::Key => {
                    let name = object_name(&commit.key);
                    if let Some(newer) = store.fence_key(&name, commit.generation)? {
                        return Ok(Reply::Refused { generation: newer });
                    }
                }
            }

            match store.apply(commit, *generation, *base, limit_bytes)? {
                Applied::Applied => Reply::Applied,
                Applied::Behind => Reply::Behind,
            }
        }
        Request::Install { name, copy, .. } => {
            store.install(name, copy, limit_bytes, routed.fencing)?;
            Reply::Installed
        }
        Request::Fetch { name, .. } => Reply::Fetched {
            copy: store.export(name)?,
        },
    })
}

// What the owner's worker does next for one commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Next {
    Wait,

    // Send the replica the object's whole file, since it is behind.
    Copy(NodeId),

    Done(Outcome),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Outcome {
    Durable,

    // A newer generation took the shard.
    Fenced { generation: u64 },

    // Too few replicas took the commit.
    Short { held: usize, needed: usize },
}

impl Outcome {
    pub(crate) fn into_result(self, what: &str) -> Result<()> {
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
// it, with `local`, the owner's worker, among them when there is one. A key's
// sandbox commits from its own worker, which need not keep a replica.
#[derive(Debug)]
pub(crate) struct CommitRound {
    local: Option<NodeId>,

    replicas: Vec<NodeId>,

    holders: BTreeSet<NodeId>,

    pending: BTreeSet<NodeId>,

    refused: Option<u64>,

    done: bool,
}

impl CommitRound {
    pub(crate) fn new(local: Option<NodeId>, replicas: &[NodeId]) -> Self {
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
    pub(crate) fn targets(&self) -> Vec<NodeId> {
        let mut targets: Vec<NodeId> = self.local.into_iter().collect();
        targets.extend(
            self.replicas
                .iter()
                .filter(|node| Some(**node) != self.local),
        );
        targets
    }

    // A replica that holds the commit, to copy the object from.
    pub(crate) fn holder(&self) -> Option<NodeId> {
        self.holders.first().copied()
    }

    // Takes a replica's answer, or `None` when it could not be reached. A
    // replica that is behind gets its copy even after the commit is durable.
    pub(crate) fn receive(&mut self, from: NodeId, reply: Option<&Reply>) -> Next {
        if !self.pending.contains(&from) {
            return Next::Wait;
        }

        match reply {
            Some(Reply::Applied | Reply::Installed) => {
                self.holders.insert(from);
                self.pending.remove(&from);
            }
            Some(Reply::Behind) if Some(from) != self.local => return Next::Copy(from),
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

    fn settle(&mut self) -> Next {
        let needed = majority(self.replicas.len());
        let anchored = self.local.is_none_or(|local| self.holders.contains(&local));
        let outcome = if anchored && self.holders.len() >= needed {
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
pub(crate) struct Transfer {
    pub(crate) name: String,

    // The version `source` holds.
    pub(crate) version: Version,

    // The newest version stamped with the claim's generation, which the
    // copies carry.
    pub(crate) stamped: Version,

    // A replica that holds the newest version, stamped or not, this worker
    // if it does.
    pub(crate) source: NodeId,

    // The replicas that answered without the stamped version, this worker
    // first if it is one.
    pub(crate) targets: Vec<NodeId>,

    // Every replica that answered with the stamped version.
    pub(crate) holders: BTreeSet<NodeId>,
}

impl Transfer {
    // Whether a majority of the replicas hold the version, this worker
    // among them when it must be, once the copies to `copied` were taken.
    pub(crate) fn durable(
        &self,
        local: Option<NodeId>,
        replicas: &[NodeId],
        copied: &BTreeSet<NodeId>,
    ) -> bool {
        let holding: BTreeSet<NodeId> = self
            .holders
            .union(copied)
            .copied()
            .filter(|node| replicas.contains(node))
            .collect();
        local.is_none_or(|local| holding.contains(&local))
            && holding.len() >= majority(replicas.len())
    }
}

// A new owner's claim of a shard at its generation, or a key's sandbox's
// claim of its object, which needs no copy on its own worker.
#[derive(Debug)]
pub(crate) struct ClaimRound {
    local: Option<NodeId>,

    // The generation the claim stamps the newest versions with.
    generation: u64,

    // Versions of an older generation than this are a removed key's and are
    // left as they are.
    floor: u64,

    replicas: Vec<NodeId>,

    previous: Vec<NodeId>,

    answers: BTreeMap<NodeId, BTreeMap<String, Version>>,

    pending: BTreeSet<NodeId>,

    refused: Option<u64>,
}

impl ClaimRound {
    pub(crate) fn new(
        local: Option<NodeId>,
        generation: u64,
        floor: u64,
        replicas: &[NodeId],
        previous: &[NodeId],
    ) -> Self {
        let pending = replicas.iter().chain(previous).copied().collect();
        Self {
            local,
            generation,
            floor,
            replicas: replicas.to_vec(),
            previous: previous.to_vec(),
            answers: BTreeMap::new(),
            pending,
            refused: None,
        }
    }

    pub(crate) fn replicas(&self) -> &[NodeId] {
        &self.replicas
    }

    // Every replica and previous replica, this worker first.
    pub(crate) fn targets(&self) -> Vec<NodeId> {
        let mut targets: Vec<NodeId> = self.local.into_iter().collect();
        targets.extend(
            self.pending
                .iter()
                .filter(|node| Some(**node) != self.local),
        );
        targets
    }

    // The newest version of the object `name` among the answers, with the
    // replicas that hold it.
    pub(crate) fn newest(&self, name: &str) -> Option<(Version, BTreeSet<NodeId>)> {
        let version = self
            .answers
            .values()
            .filter_map(|objects| objects.get(name))
            .max()
            .copied()?;
        let holders = self
            .answers
            .iter()
            .filter(|(_, objects)| objects.get(name) == Some(&version))
            .map(|(node, _)| *node)
            .collect();
        Some((version, holders))
    }

    // What `version` becomes once the claim copied it.
    pub(crate) fn stamp(&self, version: Version) -> Version {
        if version.generation < self.floor {
            return version;
        }
        Version {
            generation: version.generation.max(self.generation),
            sequence: version.sequence,
        }
    }

    pub(crate) fn receive(&mut self, from: NodeId, reply: Option<&Reply>) {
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

    // Once every replica answered or failed: each object whose newest
    // version a majority of the replicas don't hold yet, with where to copy
    // it from and to. Fails when too few replicas answered, or this worker
    // must be one and is not.
    pub(crate) fn plan(&self) -> Result<Vec<Transfer>> {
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

        if let Some(local) = self.local
            && (!self.replicas.contains(&local) || !self.answers.contains_key(&local))
        {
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
            if version.generation < self.floor {
                continue;
            }

            let stamped = self.stamp(version);
            let held = |node: &NodeId| self.answers.get(node).and_then(|objects| objects.get(name));
            let holders: BTreeSet<NodeId> = self
                .answers
                .keys()
                .copied()
                .filter(|node| held(node) == Some(&stamped))
                .collect();
            let newest_at = |node: &NodeId| {
                held(node).is_some_and(|held| *held == stamped || *held == version)
            };
            let source = match self.local {
                Some(local) if newest_at(&local) => local,
                _ => {
                    let Some(source) = holders
                        .first()
                        .or_else(|| self.answers.keys().find(|node| newest_at(node)))
                    else {
                        continue;
                    };
                    *source
                }
            };
            let Some(source_version) = held(&source).copied() else {
                continue;
            };
            let mut targets: Vec<NodeId> = self
                .replicas
                .iter()
                .copied()
                .filter(|node| self.answers.contains_key(node) && !holders.contains(node))
                .collect();
            targets.sort_by_key(|node| Some(*node) != self.local);
            if targets.is_empty() {
                continue;
            }

            transfers.push(Transfer {
                name: name.to_owned(),
                version: source_version,
                stamped,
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
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum RequestHeader {
    Claim {
        class: DurableClassId,
        shard: u16,
        generation: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        object: Option<ObjectClaim>,
    },
    Apply {
        generation: u64,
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
#[serde(deny_unknown_fields)]
struct CopyHeader {
    version: Version,
    page_size: u32,
    key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    alarm_at_ms: Option<u64>,
}

impl CopyHeader {
    fn of(copy: &ObjectFile) -> Self {
        Self {
            version: copy.version,
            page_size: copy.page_size,
            key: copy.key.clone(),
            alarm_at_ms: copy.alarm_at_ms,
        }
    }

    fn with(self, data: &[u8]) -> ObjectFile {
        ObjectFile {
            version: self.version,
            page_size: self.page_size,
            key: self.key,
            alarm_at_ms: self.alarm_at_ms,
            data: data.to_vec(),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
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
                object,
            } => join(
                &RequestHeader::Claim {
                    class: *class,
                    shard: *shard,
                    generation: *generation,
                    object: object.clone(),
                },
                &[],
            ),
            Self::Apply {
                generation,
                base,
                commit,
            } => join(
                &RequestHeader::Apply {
                    generation: *generation,
                    base: *base,
                },
                &commit.encode()?,
            ),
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
                object,
            } => Self::Claim {
                class,
                shard,
                generation,
                object,
            },
            RequestHeader::Apply { generation, base } => Self::Apply {
                generation,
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
