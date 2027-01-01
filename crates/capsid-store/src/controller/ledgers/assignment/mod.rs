// The shards of ledgers that Capsid divides among the replicas of a service.
// The list only advises: who may write is decided by the claim of each shard.
//
// A named reader has no claims, so whoever should have a shard has it. It gets a
// shard once it has read the one that this follows, and so meets the entries in
// their order.

mod balance;

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};

use capsid_authority::Loads;
use capsid_core::millis;
use capsid_database::{Result, StoreError, records};
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, LedgerId, Name, ProjectId, ShardId, WorkloadId,
    cluster::ZONE_LABEL,
    event::Detail,
    ledger::{
        AssignedShard, AssignedShards, Assignment, Binding, Ledger, Shard, ShardRole, State, Writer,
    },
    private_network::ReplicaState,
    time::UnixMillis,
    workload::{Lifecycle, Replica, Workload},
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};

use self::balance::{Group, Member, Slot, Slots, balance};
use crate::{
    controller::{
        ControllerStore, WorkerContact, events, instances, leaving,
        ledgers::{
            readers,
            segments::{PATIENCE, settled},
            shards::active_shards,
        },
        private_network::part,
        reach::{Reach, Workers},
        workloads,
    },
    named,
};

const LIST_ASSIGNED: &str = "
    SELECT w.id, b.value FROM workloads w
    JOIN workload_revisions r ON r.id = w.revision, json_each(r.record, '$.spec.ledgers') b
    WHERE w.name IS NOT NULL AND json_extract(b.value, '$.assign')";

// Another workload that has the shards of a ledger as its writer, or that is its
// reader `?4`.
const OTHER: &str = "
    SELECT w.name FROM workloads w
    JOIN workload_revisions r ON r.id = w.revision, json_each(r.record, '$.spec.ledgers') b
    WHERE w.name IS NOT NULL AND w.project = ?1 AND w.id <> ?2
        AND json_extract(b.value, '$.name') = ?3
        AND json_extract(b.value, '$.reader') IS ?4
        AND (?4 IS NOT NULL OR json_extract(b.value, '$.assign'))
    LIMIT 1";

const LIST_ASSIGNMENTS: &str = "SELECT shard, reader, record FROM shard_assignments";

const ASSIGNMENT: &str =
    "SELECT record FROM shard_assignments WHERE shard = ?1 AND reader = COALESCE(?2, '')";

const LIST_ASSIGNMENTS_OF_LEDGER: &str = "
    SELECT s.number, a.record FROM shard_assignments a
    JOIN ledger_shards s ON s.id = a.shard
    WHERE a.ledger = ?1 AND a.reader = COALESCE(?2, '')
    ORDER BY s.number";

const COUNT_HELD: &str = "
    SELECT COUNT(*) FROM shard_assignments WHERE json_extract(record, '$.holder') = ?1";

// Whether an instance has a part in a shard, by the list or, where the writer's
// shards are divided, by its claim.
const HAS_SHARD: &str = "
    SELECT EXISTS(
        SELECT 1 FROM shard_assignments a
        JOIN ledger_shards s ON s.id = a.shard
        WHERE json_extract(a.record, '$.holder') = ?1
            OR a.reader = '' AND json_extract(s.record, '$.holder.writer.instance') = ?1
            OR EXISTS(SELECT 1 FROM json_each(a.record, '$.followers') f WHERE f.value = ?1)
    )";

const PUT_ASSIGNMENT: &str = "
    INSERT INTO shard_assignments (shard, reader, ledger, record)
    VALUES (?1, COALESCE(?2, ''), ?3, ?4)
    ON CONFLICT(shard, reader) DO UPDATE SET record = excluded.record";

const DELETE_ASSIGNMENT: &str =
    "DELETE FROM shard_assignments WHERE shard = ?1 AND reader = COALESCE(?2, '')";

const DELETE_ASSIGNMENTS: &str = "DELETE FROM shard_assignments WHERE shard = ?1";

const DELETE_ASSIGNMENTS_OF_LEDGER: &str = "DELETE FROM shard_assignments WHERE ledger = ?1";

// Whose assignments: those of the ledger's writer, or those of a reader.
type Division = (ShardId, Option<Name>);

pub(crate) fn get(
    connection: &Connection,
    shard: ShardId,
    reader: Option<&Name>,
) -> Result<Option<Assignment>> {
    records::get(connection, ASSIGNMENT, params![shard, reader])
}

pub(crate) fn forget_shard(connection: &Connection, shard: ShardId) -> Result<()> {
    records::execute(connection, DELETE_ASSIGNMENTS, [shard])?;
    Ok(())
}

pub(crate) fn forget_ledger(connection: &Connection, ledger: LedgerId) -> Result<()> {
    records::execute(connection, DELETE_ASSIGNMENTS_OF_LEDGER, [ledger])?;
    Ok(())
}

// Whether `instance` still has shards to give away.
pub(crate) fn has_shards(connection: &Connection, instance: InstanceId) -> Result<bool> {
    records::exists(connection, HAS_SHARD, [instance])
}

pub(crate) fn held(connection: &Connection, instance: InstanceId) -> Result<u64> {
    records::one(connection, COUNT_HELD, [instance])
}

// Refuses a workload that asks for the shards of a ledger that Capsid divides
// among the replicas of another, or that is a reader which another is already.
pub(crate) fn check_alone(
    connection: &Connection,
    project: ProjectId,
    workload: WorkloadId,
    bindings: &[Binding],
) -> Result<()> {
    let alone = |binding: &&Binding| binding.assign || binding.reader.is_some();
    for binding in bindings.iter().filter(alone) {
        let other: Vec<String> = records::rows(
            connection,
            OTHER,
            params![project, workload, binding.name, binding.reader],
            |row| row.get(0),
        )?;
        let Some(other) = other.first() else {
            continue;
        };
        return Err(StoreError::conflict(match &binding.reader {
            Some(reader) => format!(
                "workload {other} is reader {reader} of ledger {} already",
                binding.name
            ),
            None => format!(
                "the shards of ledger {} are assigned to workload {other} already",
                binding.name
            ),
        }));
    }
    Ok(())
}

struct Assigner<'a> {
    connection: &'a Connection,

    loads: &'a Loads,

    contacts: &'a [WorkerContact],

    workers: Workers,

    instant: Instant,
}

impl Assigner<'_> {
    // The replicas of `workload` that live, with the attempt of each. `assigned`
    // are those with a part in the ledger's shards already.
    fn group(
        &self,
        workload: &Workload,
        ledger: LedgerId,
        followers: u16,
        assigned: &BTreeSet<InstanceId>,
    ) -> Result<(Group, BTreeMap<InstanceId, AttemptId>)> {
        let mut group = Group {
            members: BTreeMap::new(),
            followers: usize::from(followers),
            updating: workload
                .replicas
                .iter()
                .any(|replica| replica.active_rollout().is_some()),
        };
        let mut attempts = BTreeMap::new();
        for replica in &workload.replicas {
            for (instance, state) in self.instances(replica)? {
                if instance.observed.ended() || self.workers.reach(instance.worker) == Reach::Gone {
                    continue;
                }

                let key = (instance.attempt, ledger);
                if assigned.contains(&instance.id) {
                    self.loads.expect_ask(key, self.instant);
                }

                let Some(ready) = self.loads.asked(key, self.instant) else {
                    continue;
                };
                let leaving = state == ReplicaState::Stopping
                    || instance.handover.is_some()
                    || instance.desired != DesiredState::Running
                    || leaving::get(self.connection, instance.worker)?.is_some();
                let rollout = replica
                    .active_rollout()
                    .filter(|_| state == ReplicaState::Starting);
                attempts.insert(instance.id, instance.attempt);
                group.members.insert(
                    instance.id,
                    Member {
                        node: instance.worker,
                        zone: self.zone(&instance),
                        ready,
                        leaving,
                        replaces: rollout.map(|rollout| rollout.previous_instance),
                    },
                );
            }
        }
        Ok((group, attempts))
    }

    // A replica that is being replaced has two instances.
    fn instances(&self, replica: &Replica) -> Result<Vec<(Instance, ReplicaState)>> {
        let mut requests = vec![replica.run_request];
        if let Some(rollout) = replica.active_rollout() {
            requests.extend([rollout.selection.run_request, rollout.previous.run_request]);
        }

        requests.sort_unstable();
        requests.dedup();

        let mut instances = Vec::new();
        for request in requests {
            if let Some(instance) = instances::get_created(self.connection, request)?
                && let Some(state) = part(replica, instance.id, request)
            {
                instances.push((instance, state));
            }
        }
        Ok(instances)
    }

    fn zone(&self, instance: &Instance) -> Option<String> {
        self.contacts
            .iter()
            .find(|contact| contact.node == instance.worker)
            .and_then(|contact| contact.labels.get(ZONE_LABEL))
            .map(ToOwned::to_owned)
    }

    fn assign(
        &self,
        workload: &Workload,
        binding: &Binding,
        ledger: LedgerId,
        shards: &[Shard],
        before: &mut BTreeMap<Division, Assignment>,
        now: UnixMillis,
    ) -> Result<()> {
        let reader = binding.reader.as_ref();
        let before: Vec<Assignment> = shards
            .iter()
            .map(|shard| {
                before
                    .remove(&(shard.id, reader.cloned()))
                    .unwrap_or_default()
            })
            .collect();
        let assigned = before
            .iter()
            .flat_map(|assignment| assignment.holder.iter().chain(&assignment.followers))
            .copied()
            .collect();
        let (group, attempts) = self.group(workload, ledger, binding.followers(), &assigned)?;
        let places: Option<Places<'_>> = reader
            .map(|reader| Places::create(self.connection, ledger, reader, shards))
            .transpose()?;
        let mut slots: Slots = shards
            .iter()
            .zip(&before)
            .filter(|(shard, _)| places.as_ref().is_none_or(|places| places.follows(shard)))
            .map(|(shard, assignment)| {
                let parent = shard.parent.map(|parent| parent.shard);
                let assignment = assignment.clone();
                let slot = match &places {
                    Some(places) => Slot {
                        parent,
                        current: !places.has_all(shard),
                        claimant: assignment.holder,
                        claimable: true,
                        assignment,
                    },
                    None => Slot {
                        parent,
                        current: shard.is_current(),
                        claimant: claimant(shard, &attempts),
                        claimable: settled(shard) && shard.waiting.is_none() && !shard.restoring,
                        assignment,
                    },
                };
                (shard.number, slot)
            })
            .collect();
        balance(&group, &mut slots, now);
        for (shard, before) in shards.iter().zip(before) {
            let after = slots
                .remove(&shard.number)
                .map_or_default(|slot| slot.assignment);
            self.write(shard, reader, &before, &after, now)?;
        }
        Ok(())
    }

    fn write(
        &self,
        shard: &Shard,
        reader: Option<&Name>,
        before: &Assignment,
        after: &Assignment,
        now: UnixMillis,
    ) -> Result<()> {
        if after == before {
            return Ok(());
        }

        if *after == Assignment::default() {
            records::execute(
                self.connection,
                DELETE_ASSIGNMENT,
                params![shard.id, reader],
            )?;
        } else {
            records::execute(
                self.connection,
                PUT_ASSIGNMENT,
                params![shard.id, reader, shard.ledger, records::encode(after)?],
            )?;
        }

        if reader.is_none() && after.holder != before.holder && shard.is_current() {
            let detail = Detail::ShardAssigned {
                from: before.holder,
                to: after.holder,
            };
            events::noted(self.connection, shard, detail, now)?;
        }
        Ok(())
    }
}

// Where one reader is in the shards of a ledger.
struct Places<'a> {
    shards: BTreeMap<u32, &'a Shard>,

    read: BTreeMap<ShardId, u64>,
}

impl<'a> Places<'a> {
    fn create(
        connection: &Connection,
        ledger: LedgerId,
        reader: &Name,
        shards: &'a [Shard],
    ) -> Result<Self> {
        Ok(Self {
            shards: shards.iter().map(|shard| (shard.number, shard)).collect(),
            read: readers::positions(connection, ledger, reader)?,
        })
    }

    fn has_all(&self, shard: &Shard) -> bool {
        let read = self.read.get(&shard.id).copied().unwrap_or_default();
        readers::has_all(shard, read)
    }

    // Whether the reader needs nothing before a shard: it has the one that this
    // follows, or that one is gone.
    fn follows(&self, shard: &Shard) -> bool {
        let parent = shard
            .parent
            .and_then(|parent| self.shards.get(&parent.shard));
        shard.is_open() && parent.is_none_or(|parent| self.has_all(parent))
    }
}

// Whose claim a shard has: one of an attempt before the instance's own is as
// good as none.
fn claimant(shard: &Shard, attempts: &BTreeMap<InstanceId, AttemptId>) -> Option<InstanceId> {
    match shard.holder.as_ref()?.writer {
        Writer::Attempt { instance, attempt } => attempts
            .get(&instance)
            .is_none_or(|current| *current == attempt)
            .then_some(instance),
        Writer::Operator => None,
    }
}

impl ControllerStore {
    // Divides the shards of every ledger that a service binds with `assign`
    // among its replicas.
    pub fn assign_shards(
        &mut self,
        now: UnixMillis,
        instant: Instant,
        contacts: &[WorkerContact],
    ) -> Result<()> {
        let commits = self.commits();
        let tx = self.connection.write()?;
        let bound: Vec<(WorkloadId, String)> =
            records::rows(&tx, LIST_ASSIGNED, [], |row| Ok((row.get(0)?, row.get(1)?)))?;
        let mut before: BTreeMap<Division, Assignment> =
            records::rows(&tx, LIST_ASSIGNMENTS, [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .into_iter()
            .map(|(shard, reader, record): (_, String, String)| {
                let reader = (!reader.is_empty())
                    .then(|| Name::create(reader))
                    .transpose()?;
                Ok(((shard, reader), records::decode(&record)?))
            })
            .collect::<Result<_>>()?;
        if bound.is_empty() && before.is_empty() {
            return Ok(());
        }

        let assigner = Assigner {
            connection: &tx,
            loads: commits.loads(),
            contacts,
            workers: Workers::observe(&tx, contacts, PATIENCE, [])?,
            instant,
        };
        let shards = active_shards(&tx)?;
        for (workload, binding) in bound {
            let workload = workloads::find(&tx, workload)?;
            let binding: Binding = records::decode(&binding)?;
            let Some(ledger) = named::get_in::<Ledger>(&tx, workload.project, &binding.name)?
                .filter(|ledger| ledger.state == State::Active && ledger.source.is_none())
                .filter(|_| workload.state == Lifecycle::Active)
            else {
                continue;
            };
            let shards: Vec<Shard> = shards
                .iter()
                .filter(|shard| shard.ledger == ledger.id)
                .cloned()
                .collect();
            assigner.assign(&workload, &binding, ledger.id, &shards, &mut before, now)?;
        }

        // What is left belongs to ledgers that nobody divides any more.
        for (shard, reader) in before.keys() {
            records::execute(&tx, DELETE_ASSIGNMENT, params![shard, reader])?;
        }
        tx.commit()
    }

    // Takes the question of a replica that serves for its shards, which it asked
    // `asked_ms` after its host started, and says which it should have.
    pub fn assigned_shards(
        &self,
        instance: &Instance,
        (ledger, reader): (LedgerId, Option<&Name>),
        ready: &BTreeSet<u32>,
        asked_ms: u64,
        now: UnixMillis,
    ) -> Result<AssignedShards> {
        if instance.serves_traffic() {
            let key = (instance.attempt, ledger);
            self.commits()
                .loads()
                .record_ask(key, ready, asked_ms, Instant::now());
        }

        let rows: Vec<(u32, String)> = records::rows(
            &self.connection,
            LIST_ASSIGNMENTS_OF_LEDGER,
            params![ledger, reader],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let mut shards = Vec::new();
        for (shard, record) in rows {
            let assignment: Assignment = records::decode(&record)?;
            let Some(role) = assignment.role(instance.id) else {
                continue;
            };
            let release_ms = assignment
                .release_by
                .filter(|by| role == ShardRole::Hold && !by.reached_by(now))
                .map(|by| millis(by.duration_since(now)));
            shards.push(AssignedShard {
                shard,
                role,
                release_ms,
            });
        }

        // The rest follows from when the question is asked.
        let roles: Vec<_> = shards.iter().map(|row| (row.shard, row.role)).collect();
        Ok(AssignedShards {
            version: ContentDigest::of(records::encode(&roles)?.as_bytes()).to_string(),
            shards,
        })
    }
}

#[cfg(test)]
mod tests;
