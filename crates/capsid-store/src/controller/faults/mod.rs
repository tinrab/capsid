// Faults that a project injects into its own instances, the calls between them
// and to Capsid, and its ledgers, to test what runs there. Each ends at its
// `ends_at`, and the workers that apply one stop at that time too, even if
// they don't hear that it ended.

use std::{
    collections::{BTreeMap, BTreeSet},
    slice,
};

use capsid_core::units::DAY_MS;
use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    FaultId, Instance, InstanceId, Name, NodeId, ObservedState, ProjectId, RequestId, Runtime,
    ShardId, Valid,
    event::{Detail, Kind as EventKind},
    fault::{
        CallEffect, CallFault, EndReason, Fault, InstanceAction, InstanceFault, Kind, Party, Reach,
        ReplicaFault, Spec, State, Target as FaultTarget,
    },
    ledger::{Ledger, SegmentReason, Shard, ShardState},
    time::UnixMillis,
    workload::{State as ReplicaState, Workload},
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, events,
        instances::{self, update_instance},
        ledgers,
        workloads::scaling,
    },
    named,
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

// How long an ended fault stays listed.
const RETENTION_MS: u64 = DAY_MS;

const INSERT_FAULT: &str = "INSERT INTO faults (id, project, record) VALUES (?1, ?2, ?3)";

const UPDATE_FAULT: &str = "UPDATE faults SET record = ?2 WHERE id = ?1";

const FAULT_BY_ID: &str = concat!(
    "
    SELECT record FROM faults
    WHERE id = ?1
        AND (",
    in_scope!("?2"),
    ")"
);

const LIST_FAULTS: &str = concat!(
    "
    SELECT record FROM faults
    WHERE (",
    in_scope!("?1"),
    ")
    ORDER BY rowid"
);

const LIST_ACTIVE_FAULTS: &str = "
    SELECT record FROM faults
    WHERE json_extract(record, '$.state.kind') = 'active'
    ORDER BY rowid";

const DELETE_ENDED_FAULTS: &str = "
    DELETE FROM faults
    WHERE json_extract(record, '$.state.kind') = 'ended'
        AND json_extract(record, '$.state.at') < ?1";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    spec: Spec,

    fault: FaultId,
}

impl events::Evented for Fault {
    const KIND: EventKind = EventKind::Fault;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.id.to_string()
    }

    fn name(&self) -> Option<String> {
        None
    }

    fn state(&self) -> String {
        match &self.state {
            State::Active => "active".to_owned(),
            State::Ended { reason, .. } => reason.to_string(),
        }
    }

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        if before.is_some() {
            return Vec::new();
        }

        vec![Detail::Reason {
            reason: describe(&after.spec.kind),
        }]
    }
}

fn describe(kind: &Kind) -> String {
    let sides = |between: &[FaultTarget], and: &[FaultTarget]| {
        let list = |side: &[FaultTarget]| {
            side.iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(" ")
        };
        format!("between {} and {}", list(between), list(and))
    };
    let at = |volume: Option<&str>| volume.map_or_default(|volume| format!(" at {volume}"));
    match kind {
        Kind::Partition { between, and } => format!("partition {}", sides(between, and)),
        Kind::Delay { between, and, ms } => format!("delay {ms} ms {}", sides(between, and)),
        Kind::LostAnswers { instance, one_in } => {
            format!("lost answers of one in {one_in} writes of {instance}")
        }
        Kind::Pause { instance } => format!("pause {instance}"),
        Kind::Kill { instance } => format!("kill {instance}"),
        Kind::Clock {
            instance,
            offset_ms,
        } => format!("clock {offset_ms:+} ms {instance}"),
        Kind::DiskSlow {
            instance,
            volume,
            per_second,
        } => format!(
            "disk-slow {instance}{} {per_second} a second",
            at(volume.as_deref())
        ),
        Kind::DiskFail { instance, volume } => {
            format!("disk-fail {instance}{}", at(volume.as_deref()))
        }
        Kind::DiskFull { instance, volume } => {
            format!("disk-full {instance}{}", at(volume.as_deref()))
        }
        Kind::LoseWrites { instance } => format!("lose-writes {instance}"),
        Kind::LoseVolumes { instance } => format!("lose-volumes {instance}"),
        Kind::LedgerMove { ledger, shard } => format!("ledger-move {ledger}/{shard}"),
        Kind::LedgerReplica {
            ledger,
            shard,
            node,
            ms: Some(ms),
        } => format!("ledger-replica {ledger}/{shard} {node} delay {ms} ms"),
        Kind::LedgerReplica {
            ledger,
            shard,
            node,
            ms: None,
        } => format!("ledger-replica {ledger}/{shard} {node}"),
    }
}

fn find(connection: &Connection, scope: Scope, id: FaultId) -> Result<Fault> {
    records::find(
        connection,
        FAULT_BY_ID,
        params![id, scope.glob()],
        Resource::Fault,
        id,
    )
}

fn insert(connection: &Connection, fault: &Fault, now: UnixMillis) -> Result<()> {
    records::execute(
        connection,
        INSERT_FAULT,
        params![fault.id, fault.project, records::encode(fault)?],
    )?;
    events::record(connection, None, fault, now)
}

fn update(connection: &Connection, fault: &Fault, now: UnixMillis) -> Result<()> {
    let before = find(connection, Scope::All, fault.id)?;
    if before == *fault {
        return Ok(());
    }

    store(connection, fault)?;
    events::record(connection, Some(&before), fault, now)
}

fn store(connection: &Connection, fault: &Fault) -> Result<()> {
    records::update(
        connection,
        UPDATE_FAULT,
        params![fault.id, records::encode(fault)?],
        Resource::Fault,
        fault.id,
    )
}

fn active(connection: &Connection) -> Result<Vec<Fault>> {
    records::list(connection, LIST_ACTIVE_FAULTS, [])
}

// The instances a target names in `project`: one by its name or ID, the
// instances of a workload's replicas, or one replica's.
fn resolve(
    connection: &Connection,
    project: ProjectId,
    target: &FaultTarget,
) -> Result<BTreeSet<InstanceId>> {
    let scope = Scope::Project(project);
    let bound = |workload: &Workload, ordinal: Option<u16>| {
        workload
            .replicas
            .iter()
            .filter(|replica| ordinal.is_none_or(|ordinal| replica.ordinal == ordinal))
            .filter_map(|replica| match replica.state {
                ReplicaState::Bound { instance } => Some(instance),
                _ => None,
            })
            .collect::<BTreeSet<_>>()
    };
    let found = match target {
        FaultTarget::Api => {
            return Err(StoreError::invalid(format!("{target} is no instance")));
        }
        FaultTarget::Instance(instance) => {
            let instance: Instance =
                named::find_named(connection, scope, Target::<InstanceId>::parse(instance))?;
            BTreeSet::from([instance.id])
        }
        FaultTarget::Workload(name) => {
            let workload: Workload = named::find_named(connection, scope, name.as_str())?;
            bound(&workload, None)
        }
        FaultTarget::Replica { workload, ordinal } => {
            let workload: Workload = named::find_named(connection, scope, workload.as_str())?;
            bound(&workload, Some(*ordinal))
        }
    };
    if found.is_empty() {
        return Err(StoreError::conflict(format!("{target} runs no instance")));
    }
    Ok(found)
}

fn resolve_side(
    connection: &Connection,
    project: ProjectId,
    side: &[FaultTarget],
) -> Result<BTreeSet<Party>> {
    let mut parties = BTreeSet::new();
    for target in side {
        if *target == FaultTarget::Api {
            parties.insert(Party::Api);
            continue;
        }

        let instances = resolve(connection, project, target)?;
        parties.extend(instances.into_iter().map(Party::Instance));
    }
    Ok(parties)
}

// The one running instance that a fault of an instance names, which has no
// other fault.
fn target_instance(
    connection: &Connection,
    project: ProjectId,
    target: &FaultTarget,
) -> Result<Instance> {
    let found = resolve(connection, project, target)?;
    let [id] = found.into_iter().collect::<Vec<_>>()[..] else {
        return Err(StoreError::invalid(format!(
            "{target} names several instances; name one replica as workload/NAME/ORDINAL"
        )));
    };
    let instance = instances::find(connection, id)?;
    if !matches!(instance.observed, ObservedState::Running { .. }) {
        return Err(StoreError::conflict(format!("{target} is not running")));
    }

    if instance.fault.is_some() {
        return Err(StoreError::conflict(format!(
            "{target} already has a fault"
        )));
    }
    Ok(instance)
}

fn firecracker(instance: &Instance, target: &FaultTarget) -> Result<()> {
    if instance.spec.runtime != Runtime::Firecracker {
        return Err(StoreError::invalid(format!(
            "{target} runs under {}; this fault is only for a Firecracker instance",
            instance.spec.runtime
        )));
    }
    Ok(())
}

// The number of the volume that a fault names, among the instance's mounts.
fn volume_number(instance: &Instance, target: &FaultTarget, volume: Option<&str>) -> Result<u8> {
    let mut named = (0..)
        .zip(&instance.spec.mounts)
        .filter(|(_, mount)| volume.is_none_or(|volume| mount.target == volume));
    match (named.next(), named.next()) {
        (Some((_, mount)), None) if mount.read_only => Err(StoreError::invalid(format!(
            "{target} mounts the volume at {} read-only",
            mount.target
        ))),
        (Some((number, _)), None) => Ok(number),
        (Some(_), Some(_)) => Err(StoreError::invalid(format!(
            "{target} mounts several volumes; name the path of one"
        ))),
        (None, _) => Err(StoreError::invalid(match volume {
            Some(volume) => format!("{target} mounts no volume at {volume}"),
            None => format!("{target} mounts no volume"),
        })),
    }
}

fn find_shard(
    connection: &Connection,
    project: ProjectId,
    name: &Name,
    number: u32,
) -> Result<Shard> {
    let ledger: Ledger = named::find_named(connection, Scope::Project(project), name.as_str())?;
    ledgers::find_numbered(connection, &ledger, number)
}

// Gives the shard a new generation sequenced by its next replica.
fn move_shard(connection: &Connection, shard: &mut Shard, now: UnixMillis) -> Result<()> {
    let Some(from) = shard.sequencer else {
        return Err(StoreError::conflict("the shard has no sequencer yet"));
    };
    if !shard.previous.is_empty() || !ledgers::settled(shard) {
        return Err(StoreError::conflict(
            "the shard's last move has not settled yet",
        ));
    }

    let Some(&to) = shard.replicas.iter().find(|node| **node != from) else {
        return Err(StoreError::conflict(
            "the shard has no other replica to move to",
        ));
    };
    let before = shard.generation;
    let mut replicas = vec![to];
    replicas.extend(shard.replicas.iter().copied().filter(|node| *node != to));
    shard.replicas = replicas;
    shard.sequencer = Some(to);
    shard.generation += 1;
    shard.moved_at = now;
    shard.waiting = Some("its new sequencer has not yet aligned its replicas".to_owned());
    ledgers::update_shard(connection, shard, now)?;
    let detail = Detail::SegmentMoved {
        reason: SegmentReason::Fault,
        from: Some(from),
        to,
        before,
        generation: shard.generation,
    };
    events::noted(connection, shard, detail, now)
}

// Starts the fault: marks the instance it names, or moves the shard. Calls
// and replicas read the active faults when their routes are compiled.
fn start(
    connection: &Connection,
    id: FaultId,
    project: ProjectId,
    spec: &Spec,
    now: UnixMillis,
) -> Result<(Reach, State)> {
    let ends_at = now.after(spec.duration_ms);
    let vm = |target: &FaultTarget| -> Result<Instance> {
        let instance = target_instance(connection, project, target)?;
        firecracker(&instance, target)?;
        Ok(instance)
    };
    let mark = |mut instance: Instance, action: InstanceAction| -> Result<(Reach, State)> {
        instance.fault = Some(InstanceFault {
            fault: id,
            ends_at,
            action,
        });
        update_instance(connection, &instance, now)?;
        Ok((
            Reach::Instance {
                instance: instance.id,
            },
            State::Active,
        ))
    };
    match &spec.kind {
        Kind::Partition { between, and } | Kind::Delay { between, and, .. } => {
            let between = resolve_side(connection, project, between)?;
            let and = resolve_side(connection, project, and)?;
            if !between.is_disjoint(&and) {
                return Err(StoreError::invalid(
                    "an instance or the API is on both sides of the fault",
                ));
            }
            Ok((Reach::Calls { between, and }, State::Active))
        }
        Kind::LostAnswers { instance, .. } => Ok((
            Reach::Calls {
                between: resolve_side(connection, project, slice::from_ref(instance))?,
                and: BTreeSet::from([Party::Api]),
            },
            State::Active,
        )),
        Kind::Pause { instance } => mark(vm(instance)?, InstanceAction::Pause),
        Kind::Clock {
            instance,
            offset_ms,
        } => mark(
            vm(instance)?,
            InstanceAction::Clock {
                offset_ms: *offset_ms,
            },
        ),
        Kind::DiskSlow {
            instance: target,
            volume,
            per_second,
        } => {
            let instance = vm(target)?;
            let action = InstanceAction::DiskSlow {
                volume: volume_number(&instance, target, volume.as_deref())?,
                per_second: *per_second,
            };
            mark(instance, action)
        }
        Kind::DiskFail {
            instance: target,
            volume,
        } => {
            let instance = vm(target)?;
            let action = InstanceAction::DiskFail {
                attempt: instance.attempt,
                volume: volume_number(&instance, target, volume.as_deref())?,
            };
            mark(instance, action)
        }
        Kind::DiskFull {
            instance: target,
            volume,
        } => {
            let instance = vm(target)?;
            let action = InstanceAction::DiskFull {
                volume: volume_number(&instance, target, volume.as_deref())?,
            };
            mark(instance, action)
        }
        Kind::LoseWrites { instance: target } => {
            let instance = vm(target)?;
            let attempt = instance.attempt;
            mark(instance, InstanceAction::LoseWrites { attempt })
        }
        Kind::LoseVolumes { instance: target } => {
            let instance = target_instance(connection, project, target)?;
            if instance.spec.rebuild.is_none() {
                return Err(StoreError::invalid(format!(
                    "{target} isn't a replica whose volumes all have `rebuild`"
                )));
            }

            let attempt = instance.attempt;
            mark(instance, InstanceAction::LoseVolumes { attempt })
        }
        Kind::Kill { instance: target } => {
            let instance = target_instance(connection, project, target)?;
            let attempt = instance.attempt;
            mark(instance, InstanceAction::Kill { attempt })
        }
        Kind::LedgerMove { ledger, shard } => {
            let mut shard = find_shard(connection, project, ledger, *shard)?;
            move_shard(connection, &mut shard, now)?;
            Ok((
                Reach::LedgerShard { shard: shard.id },
                State::Ended {
                    at: now,
                    reason: EndReason::Done,
                },
            ))
        }
        Kind::LedgerReplica {
            ledger,
            shard,
            node,
            ..
        } => {
            let shard = find_shard(connection, project, ledger, *shard)?;
            if !shard.replicas.contains(node) || shard.sequencer == Some(*node) {
                return Err(StoreError::conflict(format!(
                    "{node} keeps no replica of the shard but its sequencer's"
                )));
            }
            Ok((Reach::LedgerShard { shard: shard.id }, State::Active))
        }
    }
}

// Undoes what `start` marked on an instance; the routes drop the rest once
// the fault is no longer active.
fn undo(connection: &Connection, fault: &Fault, now: UnixMillis) -> Result<()> {
    let Reach::Instance { instance } = fault.reach else {
        return Ok(());
    };
    let Some(mut instance) = instances::get(connection, instance)? else {
        return Ok(());
    };
    if instance
        .fault
        .as_ref()
        .is_some_and(|marked| marked.fault == fault.id)
    {
        instance.fault = None;
        update_instance(connection, &instance, now)?;
    }
    Ok(())
}

fn end(
    connection: &Connection,
    mut fault: Fault,
    reason: EndReason,
    now: UnixMillis,
) -> Result<Fault> {
    fault.state = State::Ended { at: now, reason };
    undo(connection, &fault, now)?;
    update(connection, &fault, now)?;
    Ok(fault)
}

// Has a replica with empty volumes take the place of the one that the fault
// killed, once it has ended. Answers whether it did.
fn start_empty(connection: &Connection, fault: &Fault, now: UnixMillis) -> Result<bool> {
    let (Kind::LoseVolumes { .. }, Reach::Instance { instance }) = (&fault.spec.kind, &fault.reach)
    else {
        return Ok(false);
    };
    match instances::get(connection, *instance)? {
        Some(instance) if instance.observed.ended() => {
            scaling::start_empty(connection, &instance, now)
        }
        _ => Ok(false),
    }
}

// Why an active fault ends now, if it does.
fn ending(connection: &Connection, fault: &Fault, now: UnixMillis) -> Result<Option<EndReason>> {
    if fault.ends_at.reached_by(now) {
        return Ok(Some(EndReason::Expired));
    }

    Ok(match fault.reach {
        Reach::Instance { instance } => match instances::get(connection, instance)? {
            None => Some(EndReason::Gone),
            Some(instance) => match &instance.fault {
                // One that is for a single attempt is done once another runs.
                Some(marked) if marked.fault == fault.id => marked
                    .action
                    .attempt()
                    .is_some_and(|attempt| attempt != instance.attempt)
                    .then_some(EndReason::Done),
                _ => Some(EndReason::Gone),
            },
        },
        Reach::LedgerShard { shard } => ledgers::get_shard(connection, shard)?
            .is_none_or(|shard| shard.state != ShardState::Active)
            .then_some(EndReason::Gone),
        Reach::Calls { .. } => None,
    })
}

impl ControllerStore {
    pub fn create_fault(
        &mut self,
        request: RequestId,
        spec: Valid<Spec>,
        now: UnixMillis,
    ) -> Result<Fault> {
        let project = self.project();
        let spec = spec.into_inner();
        let tx = self.connection.write()?;
        if let Some(id) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Fault,
            request,
            |old: Receipt| (old.spec == spec).then_some(old.fault),
        )? {
            return find(&tx, self.scope, id);
        }

        let id = FaultId::new();
        let (reach, state) = start(&tx, id, project, &spec, now)?;
        let fault = Fault {
            id,
            project,
            ends_at: now.after(spec.duration_ms),
            spec: spec.clone(),
            reach,
            effects: BTreeMap::new(),
            created_at: now,
            state,
        };
        insert(&tx, &fault, now)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Fault,
            request,
            &Receipt { spec, fault: id },
            now,
        )?;
        tx.commit()?;
        Ok(fault)
    }

    pub fn list_faults(&self) -> Result<Vec<Fault>> {
        records::list(&self.connection, LIST_FAULTS, [self.scope.glob()])
    }

    pub fn find_fault(&self, id: FaultId) -> Result<Fault> {
        find(&self.connection, self.scope, id)
    }

    // Ends a fault before its time; one that has ended stays as it was.
    pub fn remove_fault(&mut self, id: FaultId, now: UnixMillis) -> Result<Fault> {
        let tx = self.connection.write()?;
        let fault = find(&tx, self.scope, id)?;
        if !fault.active() {
            return Ok(fault);
        }

        let ended = end(&tx, fault, EndReason::Removed, now)?;
        tx.commit()?;
        Ok(ended)
    }

    // How often faults took effect on `node`, which counts from zero again
    // when it restarts.
    pub fn report_faults(&mut self, node: NodeId, effects: &BTreeMap<FaultId, u64>) -> Result<()> {
        let tx = self.connection.write()?;
        for (&id, &count) in effects {
            let found = records::get(&tx, FAULT_BY_ID, params![id, Scope::All.glob()])?;
            let Some::<Fault>(mut fault) = found else {
                continue;
            };
            let known = fault.effects.entry(node).or_default();
            if *known >= count {
                continue;
            }

            *known = count;
            store(&tx, &fault)?;
        }
        tx.commit()
    }

    // Ends the faults whose time ran out, whose kill is done, or whose
    // instance or ledger is gone, and forgets those that ended long ago.
    pub fn end_faults(&mut self, now: UnixMillis) -> Result<Vec<Fault>> {
        let tx = self.connection.write()?;
        let mut ended = Vec::new();
        for fault in active(&tx)? {
            let reason = if start_empty(&tx, &fault, now)? {
                Some(EndReason::Done)
            } else {
                ending(&tx, &fault, now)?
            };
            if let Some(reason) = reason {
                ended.push(end(&tx, fault, reason, now)?);
            }
        }

        records::execute(&tx, DELETE_ENDED_FAULTS, [now.before(RETENTION_MS)])?;
        tx.commit()?;
        Ok(ended)
    }
}

// The faults of calls to or from the instances on `node`.
pub(crate) fn call_faults(connection: &Connection, node: NodeId) -> Result<Vec<CallFault>> {
    let runs_here = |party: &Party| {
        let Party::Instance(instance) = party else {
            return Ok(false);
        };
        let instance = instances::get(connection, *instance)?;
        Ok::<_, StoreError>(instance.is_some_and(|instance| instance.worker == node))
    };
    let mut found = Vec::new();
    for fault in active(connection)? {
        let Reach::Calls { between, and } = fault.reach else {
            continue;
        };
        let mut here = false;
        for party in between.iter().chain(&and) {
            here = here || runs_here(party)?;
        }

        if !here {
            continue;
        }

        let effect = match fault.spec.kind {
            Kind::Delay { ms, .. } => CallEffect::Hold { ms },
            Kind::LostAnswers { one_in, .. } => CallEffect::LoseAnswer { one_in },
            _ => CallEffect::Cut,
        };
        found.push(CallFault {
            fault: fault.id,
            ends_at: fault.ends_at,
            between,
            and,
            effect,
        });
    }
    Ok(found)
}

// What the sequencer of a ledger's shard does to its replicas.
pub(crate) fn replica_faults(connection: &Connection, shard: ShardId) -> Result<Vec<ReplicaFault>> {
    Ok(active(connection)?
        .into_iter()
        .filter_map(|fault| match (&fault.reach, &fault.spec.kind) {
            (Reach::LedgerShard { shard: reached }, Kind::LedgerReplica { node, ms, .. })
                if *reached == shard =>
            {
                Some(ReplicaFault {
                    fault: fault.id,
                    ends_at: fault.ends_at,
                    node: *node,
                    delay_ms: *ms,
                })
            }
            _ => None,
        })
        .collect())
}
