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
//   claim.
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
//   commit its predecessor's majority acknowledged. A whole copy sent for a
//   commit is fenced like the commit itself.
// - Why a key's worker shows a voucher. A replica's routes don't say where each
//   key's sandbox runs, and a claim at a high generation would shut the real
//   one out. So the leader signs a voucher for the worker of each sandbox,
//   which names the key and its generation, and a replica takes requests for
//   one key only with it.
// - Why a sandbox's claims are numbered. A sandbox whose commit failed claims
//   its object again at the same generation. The failed commit may sit on one
//   replica that the claim didn't reach, and the sandbox then writes another
//   commit of the same sequence. If both were one version, that replica would
//   count as holding the second commit, and a later claim could take the
//   first in its place. So a version also carries the number of its writer's
//   claim, which each claim raises, and a claim stamps what it serves with
//   it. An owner's worker keeps each commit itself before it sends it, so its
//   claims need no number.

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use capsid_error::{Error, Result};
use capsid_identity::Voucher;
use capsid_model::{
    DurableClassId, NodeId, ProjectId, cluster::majority, private_network::Fencing,
};
use capsid_protocol::durable::Commit;
use capsid_quorum::{ClaimAnswers, Fence, Quorum, fence};
use serde::{Deserialize, Serialize};

use crate::{
    seat::KeySeat,
    shard::{Applied, ObjectFile, ShardStore, Version, Writer, object_name},
};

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
    // version is `base`; `claim` is its writer's.
    Apply {
        generation: u64,
        claim: u64,
        base: Option<Version>,
        commit: Arc<Commit>,
    },

    // Take a whole copy of an object. In a key-fenced shard the object must
    // still accept `writer`, whose commit or claim counts the copy; the
    // keeper's copies to new replicas name none.
    Install {
        class: DurableClassId,
        shard: u16,
        generation: u64,
        name: String,
        writer: Option<Writer>,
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

    // The name of the one object it is about; none for a claim of the whole
    // shard.
    pub(crate) fn object(&self) -> Option<String> {
        match self {
            Self::Claim { object, .. } => object.as_ref().map(|object| object_name(&object.key)),
            Self::Apply { commit, .. } => Some(object_name(&commit.key)),
            Self::Install { name, .. } | Self::Fetch { name, .. } => Some(name.clone()),
        }
    }

    // The writer it writes an object as; none for a read, and for what only
    // the shard's keeper sends.
    pub(crate) fn writer(&self) -> Option<Writer> {
        match self {
            Self::Claim { object, .. } => object.as_ref().map(|object| object.writer),
            Self::Apply { claim, commit, .. } => Some(Version::of(commit, *claim).writer()),
            Self::Install { writer, .. } => *writer,
            Self::Fetch { .. } => None,
        }
    }
}

// A request on its way to a replica, with the voucher for the seat of the key
// it is about, if its worker has one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    pub request: Request,

    pub voucher: Option<Voucher>,
}

// The key whose object a key's sandbox claims, with the claim's own number.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectClaim {
    pub key: String,

    pub writer: Writer,
}

// What a replica's own routes say of a shard: its project, its generation, the
// worker that may claim the whole shard at it, how its writers are fenced, and
// whether it has replicas that still have to be copied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Routed {
    pub(crate) project: ProjectId,

    pub(crate) generation: u64,

    pub(crate) keeper: Option<NodeId>,

    pub(crate) fencing: Fencing,

    pub(crate) copying: bool,
}

impl Routed {
    // Refuses a request at the shard's generation that `from`, with `seat`, may
    // not make.
    //
    // A shard fenced by its owner takes every request only from the owner's
    // worker. In a key-fenced shard each key's sandbox writes from its own
    // worker, which shows the key's seat for it; the keeper writes no key, and
    // claims the whole shard only to copy it to new replicas.
    fn check(&self, from: NodeId, request: &Request, seat: Option<&KeySeat>) -> Result<()> {
        let keeps = self.keeper == Some(from);
        let seated = seat.is_some_and(|seat| seat.covers(self.project, request));
        let allowed = match (self.fencing, request) {
            (Fencing::Shard, _) => keeps,
            (Fencing::Key, Request::Fetch { .. }) => keeps || seated,
            (Fencing::Key, _) if request.writer().is_some() => seated,
            (Fencing::Key, _) => keeps && self.copying,
        };
        if !allowed {
            return Err(Error::denied(format!(
                "worker {from} neither owns the shard at generation {} nor showed a seat for its request",
                self.generation
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Reply {
    // The objects follow the header as JSON, since a shard may hold many.
    Claimed {
        #[serde(skip)]
        objects: BTreeMap<String, Version>,
    },

    Applied,

    // The replica holds another version of the object than the commit
    // follows.
    Behind,

    Installed,

    Fetched {
        copy: Option<ObjectFile>,
    },

    // The replica accepted, or is routed at, a newer generation.
    Refused {
        generation: u64,
    },

    // The replica's routes are older than the request; it may take it once
    // they catch up.
    Stale {
        generation: u64,
    },
}

// Answers a request from worker `from`, which holds `seat`, for a shard that
// this worker keeps, as this worker's routes describe it. In a key-fenced shard
// each object refuses a writer older than one it accepted.
pub(crate) fn serve(
    store: &mut ShardStore,
    routed: Routed,
    from: NodeId,
    request: &Request,
    seat: Option<&KeySeat>,
    limit_bytes: u64,
) -> Result<Reply> {
    let generation = request.generation();
    if generation == routed.generation {
        routed.check(from, request, seat)?;
    }

    match fence(store.accepted(), routed.generation, generation) {
        Fence::Accepted => store.accept(generation)?,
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
            if let Some(newer) = store.fence_key(&name, object.writer)? {
                return Ok(Reply::Refused {
                    generation: newer.generation,
                });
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
            claim,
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
                    let writer = Version::of(commit, *claim).writer();
                    if let Some(newer) = store.fence_key(&object_name(&commit.key), writer)? {
                        return Ok(Reply::Refused {
                            generation: newer.generation,
                        });
                    }
                }
            }

            match store.apply(commit, *claim, *generation, *base, limit_bytes)? {
                Applied::Applied => Reply::Applied,
                Applied::Behind => Reply::Behind,
            }
        }
        Request::Install {
            name, writer, copy, ..
        } => {
            if routed.fencing == Fencing::Key
                && let Some(writer) = writer
            {
                // It would shut out every sandbox that the key has after it.
                if copy.object.version.writer() > *writer {
                    return Err(Error::denied(format!(
                        "worker {from} sent a copy that is newer than its own claim"
                    )));
                }

                if let Some(newer) = store.fence_key(name, *writer)? {
                    return Ok(Reply::Refused {
                        generation: newer.generation,
                    });
                }
            }

            store.install(name, copy, limit_bytes, routed.fencing)?;
            Reply::Installed
        }
        Request::Fetch { name, .. } => {
            // The sandbox before the key's newest one reads nothing more either.
            if routed.keeper != Some(from)
                && let Some(seat) = seat
            {
                let generation = store.writer(name)?.generation;
                if generation > seat.generation {
                    return Ok(Reply::Refused { generation });
                }
            }

            Reply::Fetched {
                copy: store.export(name)?,
            }
        }
    })
}

// A whole copy of an object that `target` takes from `source`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CopyStep {
    pub(crate) source: NodeId,

    pub(crate) target: NodeId,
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

    // The pending replicas that answered they are behind, until each gets a
    // copy.
    behind: BTreeSet<NodeId>,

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
            behind: BTreeSet::new(),
            refused: None,
            done: false,
        }
    }

    // The replicas to send the commit to.
    pub(crate) fn targets(&self) -> Vec<NodeId> {
        self.replicas
            .iter()
            .copied()
            .filter(|node| self.pending.contains(node))
            .collect()
    }

    // Where a replica that is behind copies the object from: the owner's
    // worker, or for a key's sandbox a replica that took the commit.
    fn source(&self) -> Option<NodeId> {
        self.local.or_else(|| self.holders.first().copied())
    }

    // The next replica to send a copy, even after the commit is durable. One
    // that is behind waits here until a replica can give the copy.
    pub(crate) fn next_copy(&mut self) -> Option<CopyStep> {
        let source = self.source()?;
        let target = self.behind.pop_first()?;
        Some(CopyStep { source, target })
    }

    // Whether a replica still has to answer.
    pub(crate) fn is_waiting(&self) -> bool {
        self.pending != self.behind
    }

    // Takes a replica's answer, or `None` when it could not be reached, and
    // returns the outcome once.
    pub(crate) fn receive(&mut self, from: NodeId, reply: Option<&Reply>) -> Option<Outcome> {
        if !self.pending.contains(&from) {
            return None;
        }

        match reply {
            Some(Reply::Applied | Reply::Installed) => {
                self.holders.insert(from);
                self.pending.remove(&from);
            }
            Some(Reply::Behind) if Some(from) != self.local => {
                self.behind.insert(from);
            }
            Some(Reply::Refused { generation }) => {
                self.refused = self.refused.max(Some(*generation));
                self.pending.remove(&from);
            }
            _ => {
                self.pending.remove(&from);
            }
        }

        if self.done { None } else { self.settle() }
    }

    fn settle(&mut self) -> Option<Outcome> {
        let needed = majority(self.replicas.len());
        let anchored = self.local.is_none_or(|local| self.holders.contains(&local));
        // Replicas that are behind can still take the commit from a source.
        let undecided = self.is_waiting() || !self.behind.is_empty() && self.source().is_some();
        let outcome = if anchored && self.holders.len() >= needed {
            Outcome::Durable
        } else if undecided {
            return None;
        } else if let Some(generation) = self.refused {
            Outcome::Fenced { generation }
        } else {
            Outcome::Short {
                held: self.holders.len(),
                needed,
            }
        };
        self.done = true;
        Some(outcome)
    }
}

// The newest version of one object among a claim's answers, and the
// replicas it must be copied to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Transfer {
    pub(crate) name: String,

    // The version `source` holds.
    pub(crate) version: Version,

    // The newest version stamped with the claim's writer, which the copies
    // carry.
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

    // The writer the claim stamps the newest versions with.
    writer: Writer,

    // Versions of an older generation than this are a removed key's and are
    // left as they are.
    floor: u64,

    claim: ClaimAnswers<BTreeMap<String, Version>>,

    pending: BTreeSet<NodeId>,
}

impl ClaimRound {
    pub(crate) fn new(
        local: Option<NodeId>,
        writer: Writer,
        floor: u64,
        replicas: &[NodeId],
        previous: &[NodeId],
    ) -> Self {
        let quorum = Quorum {
            replicas: replicas.to_vec(),
            previous: previous.to_vec(),
        };
        Self {
            local,
            writer,
            floor,
            pending: quorum.members(),
            claim: ClaimAnswers::new(quorum),
        }
    }

    pub(crate) fn writer(&self) -> Writer {
        self.writer
    }

    pub(crate) fn replicas(&self) -> &[NodeId] {
        self.claim.replicas()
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
        let answers = self.claim.answers();
        let version = answers
            .values()
            .filter_map(|objects| objects.get(name))
            .max()
            .copied()?;
        let holders = answers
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

        let writer = version.writer().max(self.writer);
        Version {
            generation: writer.generation,
            claim: writer.claim,
            sequence: version.sequence,
        }
    }

    // Takes a replica's answer, or why it gave none.
    pub(crate) fn receive(&mut self, from: NodeId, reply: Result<Reply>) {
        if !self.pending.remove(&from) {
            return;
        }

        match reply {
            Ok(Reply::Claimed { objects }) => self.claim.answered(from, objects),
            Ok(Reply::Refused { generation }) => self.claim.refused(generation),
            Ok(Reply::Stale { generation }) => self.claim.missed(
                from,
                &Error::busy(format!("its routes name generation {generation} still")),
            ),
            Ok(_) => self
                .claim
                .missed(from, &Error::unexpected_reply("a replica")),
            Err(error) => self.claim.missed(from, &error),
        }
    }

    pub(crate) fn is_decided(&self) -> bool {
        self.claim.is_decided()
    }

    // Each object whose newest version a majority of the replicas don't hold
    // yet, with where to copy it from and to. Fails when too few replicas
    // answered, or this worker must be one and is not.
    pub(crate) fn plan(&self) -> Result<Vec<Transfer>> {
        self.claim.check("the shard")?;
        let (answers, replicas) = (self.claim.answers(), self.replicas());
        if let Some(local) = self.local
            && (!replicas.contains(&local) || !answers.contains_key(&local))
        {
            return Err(Error::conflict(
                "the owner's worker is not one of the shard's replicas",
            ));
        }

        let mut newest: BTreeMap<&str, Version> = BTreeMap::new();
        for objects in answers.values() {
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
            let held = |node: &NodeId| answers.get(node).and_then(|objects| objects.get(name));
            let holders: BTreeSet<NodeId> = answers
                .keys()
                .copied()
                .filter(|node| held(node) == Some(&stamped))
                .collect();
            let newest_at =
                |node: &NodeId| held(node).is_some_and(|held| *held == stamped || *held == version);
            let source = match self.local {
                Some(local) if newest_at(&local) => local,
                _ => {
                    let Some(source) = holders
                        .first()
                        .or_else(|| answers.keys().find(|node| newest_at(node)))
                    else {
                        continue;
                    };
                    *source
                }
            };
            let Some(source_version) = held(&source).copied() else {
                continue;
            };
            let mut targets: Vec<NodeId> = replicas
                .iter()
                .copied()
                .filter(|node| answers.contains_key(node) && !holders.contains(node))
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
// bytes follow it, which may be longer than a frame of
// `capsid_protocol::entries`.
#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum RequestHeader<'a> {
    Claim {
        class: DurableClassId,
        shard: u16,
        generation: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        object: Option<ObjectClaim>,
    },
    Apply {
        generation: u64,
        claim: u64,
        base: Option<Version>,
    },
    Install {
        class: DurableClassId,
        shard: u16,
        generation: u64,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        writer: Option<Writer>,
        copy: Cow<'a, ObjectFile>,
    },
    Fetch {
        class: DurableClassId,
        shard: u16,
        generation: u64,
        name: String,
    },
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

impl Message {
    pub fn encode(&self) -> Result<Vec<u8>> {
        join(&self.voucher, &self.request.encode()?)
    }

    pub fn decode(encoded: &[u8]) -> Result<Self> {
        let (voucher, request) = split(encoded)?;
        Ok(Self {
            request: Request::decode(request)?,
            voucher,
        })
    }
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
                claim,
                base,
                commit,
            } => join(
                &RequestHeader::Apply {
                    generation: *generation,
                    claim: *claim,
                    base: *base,
                },
                &commit.encode()?,
            ),
            Self::Install {
                class,
                shard,
                generation,
                name,
                writer,
                copy,
            } => join(
                &RequestHeader::Install {
                    class: *class,
                    shard: *shard,
                    generation: *generation,
                    name: name.clone(),
                    writer: *writer,
                    copy: Cow::Borrowed(copy),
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
            RequestHeader::Apply {
                generation,
                claim,
                base,
            } => Self::Apply {
                generation,
                claim,
                base,
                commit: Arc::new(Commit::decode(body)?),
            },
            RequestHeader::Install {
                class,
                shard,
                generation,
                name,
                writer,
                copy,
            } => Self::Install {
                class,
                shard,
                generation,
                name,
                writer,
                copy: Arc::new(ObjectFile {
                    data: body.to_vec(),
                    ..copy.into_owned()
                }),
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
            Self::Claimed { objects } => join(self, &serde_json::to_vec(objects)?),
            Self::Fetched { copy: Some(copy) } => join(self, &copy.data),
            _ => join(self, &[]),
        }
    }

    pub fn decode(encoded: &[u8]) -> Result<Self> {
        let (mut reply, body) = split(encoded)?;
        match &mut reply {
            Self::Claimed { objects } => *objects = serde_json::from_slice(body)?,
            Self::Fetched { copy: Some(copy) } => copy.data = body.to_vec(),
            _ => {}
        }
        Ok(reply)
    }
}

#[cfg(test)]
mod tests;
