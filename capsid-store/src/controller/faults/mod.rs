// Faults that a project injects into its own instances, the private calls
// between them, and its ledgers, to test what runs there. Each ends at its
// `ends_at`, and the workers that apply one stop at that time too, even if
// they don't hear that it ended.

use std::collections::BTreeSet;

use capsid_core::units::DAY_MS;
use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    FaultId, Instance, InstanceId, LedgerId, ObservedState, ProjectId, RequestId, Runtime, Valid,
    event::{Detail, Kind as EventKind},
    fault::{
        CallFault, EndReason, Fault, InstanceAction, InstanceFault, Kind, Reach, ReplicaFault,
        Spec, State, Target as FaultTarget,
    },
    ledger::{Ledger, SegmentReason, State as LedgerState},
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

const ACTIVE_FAULTS: &str = "
    SELECT record FROM faults
    WHERE json_extract(record, '$.state.kind') = 'active'
    ORDER BY rowid";

const TRIM_ENDED: &str = "
    DELETE FROM faults
    WHERE json_extract(record, '$.state.kind') = 'ended'
        AND json_extract(record, '$.state.at') < ?1";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    spec: Spec,

    fault: Fault,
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
    match kind {
        Kind::Partition { between, and } => format!("partition {}", sides(between, and)),
        Kind::Delay { between, and, ms } => format!("delay {ms} ms {}", sides(between, and)),
        Kind::Pause { instance } => format!("pause {instance}"),
        Kind::Kill { instance } => format!("kill {instance}"),
        Kind::Clock {
            instance,
            offset_ms,
        } => format!("clock {offset_ms:+} ms {instance}"),
        Kind::LedgerMove { ledger } => format!("ledger-move {ledger}"),
        Kind::LedgerReplica {
            ledger,
            node,
            ms: Some(ms),
        } => format!("ledger-replica {ledger} {node} delay {ms} ms"),
        Kind::LedgerReplica {
            ledger,
            node,
            ms: None,
        } => format!("ledger-replica {ledger} {node}"),
    }
}

fn insert(connection: &Connection, fault: &Fault) -> Result<()> {
    records::execute(
        connection,
        INSERT_FAULT,
        params![fault.id, fault.project, records::encode(fault)?],
    )?;
    events::record(connection, None, fault, fault.created_at)
}

fn save(connection: &Connection, before: &Fault, fault: &Fault, now: UnixMillis) -> Result<()> {
    records::update(
        connection,
        UPDATE_FAULT,
        params![fault.id, records::encode(fault)?],
        Resource::Fault,
        fault.id,
    )?;
    events::record(connection, Some(before), fault, now)
}

fn active(connection: &Connection) -> Result<Vec<Fault>> {
    records::list(connection, ACTIVE_FAULTS, [])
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
) -> Result<BTreeSet<InstanceId>> {
    let mut instances = BTreeSet::new();
    for target in side {
        instances.extend(resolve(connection, project, target)?);
    }
    Ok(instances)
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
            "{target} runs under {}; only a Firecracker instance can be paused or have its clock stepped",
            instance.spec.runtime
        )));
    }
    Ok(())
}

fn find_ledger(connection: &Connection, project: ProjectId, name: &str) -> Result<Ledger> {
    named::find_named(connection, Scope::Project(project), name)
}

// Gives the ledger a new generation sequenced by its next replica.
fn move_ledger(connection: &Connection, ledger: &mut Ledger, now: UnixMillis) -> Result<()> {
    let Some(from) = ledger.sequencer else {
        return Err(StoreError::conflict("the ledger has no sequencer yet"));
    };
    if !ledger.previous.is_empty() || !ledgers::settled(ledger) {
        return Err(StoreError::conflict(
            "the ledger's last move has not settled yet",
        ));
    }

    let Some(&to) = ledger.replicas.iter().find(|node| **node != from) else {
        return Err(StoreError::conflict(
            "the ledger has no other replica to move to",
        ));
    };
    let before = ledger.generation;
    let mut replicas = vec![to];
    replicas.extend(ledger.replicas.iter().copied().filter(|node| *node != to));
    ledger.replicas = replicas;
    ledger.sequencer = Some(to);
    ledger.generation += 1;
    ledger.moved_at = now;
    ledger.waiting = Some("its new sequencer has not yet aligned its replicas".to_owned());
    ledgers::update(connection, ledger, now)?;
    let detail = Detail::SegmentMoved {
        reason: SegmentReason::Fault,
        from: Some(from),
        to,
        before,
        generation: ledger.generation,
    };
    events::noted(connection, ledger, detail, now)
}

// Starts the fault: marks the instance it names, or moves the ledger. Calls
// and replicas read the active faults when their routes are compiled.
fn start(
    connection: &Connection,
    id: FaultId,
    project: ProjectId,
    spec: &Spec,
    now: UnixMillis,
) -> Result<(Reach, State)> {
    let ends_at = now.after(spec.duration_ms);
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
                    "an instance is on both sides of the fault",
                ));
            }
            Ok((Reach::Calls { between, and }, State::Active))
        }
        Kind::Pause { instance: target } => {
            let instance = target_instance(connection, project, target)?;
            firecracker(&instance, target)?;
            mark(instance, InstanceAction::Pause)
        }
        Kind::Clock {
            instance: target,
            offset_ms,
        } => {
            let instance = target_instance(connection, project, target)?;
            firecracker(&instance, target)?;
            mark(
                instance,
                InstanceAction::Clock {
                    offset_ms: *offset_ms,
                },
            )
        }
        Kind::Kill { instance: target } => {
            let instance = target_instance(connection, project, target)?;
            let attempt = instance.attempt;
            mark(instance, InstanceAction::Kill { attempt })
        }
        Kind::LedgerMove { ledger } => {
            let mut ledger = find_ledger(connection, project, ledger.as_str())?;
            move_ledger(connection, &mut ledger, now)?;
            Ok((
                Reach::Ledger { ledger: ledger.id },
                State::Ended {
                    at: now,
                    reason: EndReason::Done,
                },
            ))
        }
        Kind::LedgerReplica { ledger, node, .. } => {
            let ledger = find_ledger(connection, project, ledger.as_str())?;
            if !ledger.replicas.contains(node) || ledger.sequencer == Some(*node) {
                return Err(StoreError::conflict(format!(
                    "{node} keeps no replica of the ledger but its sequencer's"
                )));
            }
            Ok((Reach::Ledger { ledger: ledger.id }, State::Active))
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
    fault: &Fault,
    reason: EndReason,
    now: UnixMillis,
) -> Result<Fault> {
    let mut ended = fault.clone();
    ended.state = State::Ended { at: now, reason };
    undo(connection, &ended, now)?;
    save(connection, fault, &ended, now)?;
    Ok(ended)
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
                Some(marked) if marked.fault == fault.id => match marked.action {
                    // The kill is done once another attempt runs.
                    InstanceAction::Kill { attempt } if attempt != instance.attempt => {
                        Some(EndReason::Done)
                    }
                    _ => None,
                },
                _ => Some(EndReason::Gone),
            },
        },
        Reach::Ledger { ledger } => {
            let ledger = ledgers::get(connection, ledger)?;
            ledger
                .is_none_or(|ledger| ledger.state != LedgerState::Active)
                .then_some(EndReason::Gone)
        }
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
        if let Some(fault) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Fault,
            request,
            |old: Receipt| (old.spec == spec).then_some(old.fault),
        )? {
            return Ok(fault);
        }

        let id = FaultId::new();
        let (reach, state) = start(&tx, id, project, &spec, now)?;
        let fault = Fault {
            id,
            project,
            ends_at: now.after(spec.duration_ms),
            spec: spec.clone(),
            reach,
            created_at: now,
            state,
        };
        insert(&tx, &fault)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Fault,
            request,
            &Receipt {
                spec,
                fault: fault.clone(),
            },
            now,
        )?;
        tx.commit()?;
        Ok(fault)
    }

    pub fn list_faults(&self) -> Result<Vec<Fault>> {
        records::list(&self.connection, LIST_FAULTS, [self.scope.glob()])
    }

    pub fn find_fault(&self, id: FaultId) -> Result<Fault> {
        records::get(
            &self.connection,
            FAULT_BY_ID,
            params![id, self.scope.glob()],
        )?
        .ok_or_else(|| StoreError::missing(Resource::Fault, id.to_string()))
    }

    // Ends a fault before its time; one that has ended stays as it was.
    pub fn remove_fault(&mut self, id: FaultId, now: UnixMillis) -> Result<Fault> {
        let tx = self.connection.write()?;
        let fault: Fault = records::get(&tx, FAULT_BY_ID, params![id, self.scope.glob()])?
            .ok_or_else(|| StoreError::missing(Resource::Fault, id.to_string()))?;
        if !fault.active() {
            return Ok(fault);
        }

        let ended = end(&tx, &fault, EndReason::Removed, now)?;
        tx.commit()?;
        Ok(ended)
    }

    // Ends the faults whose time ran out, whose kill is done, or whose
    // instance or ledger is gone, and forgets those that ended long ago.
    pub fn end_faults(&mut self, now: UnixMillis) -> Result<Vec<Fault>> {
        let tx = self.connection.write()?;
        let mut ended = Vec::new();
        for fault in active(&tx)? {
            if let Some(reason) = ending(&tx, &fault, now)? {
                ended.push(end(&tx, &fault, reason, now)?);
            }
        }

        records::execute(&tx, TRIM_ENDED, [now.before(RETENTION_MS)])?;
        tx.commit()?;
        Ok(ended)
    }
}

// The partitions and delays of calls to or from the instances in `local`.
pub(crate) fn call_faults(
    connection: &Connection,
    local: &BTreeSet<InstanceId>,
) -> Result<Vec<CallFault>> {
    Ok(active(connection)?
        .into_iter()
        .filter_map(|fault| {
            let Reach::Calls { between, and } = fault.reach else {
                return None;
            };
            let delay_ms = match fault.spec.kind {
                Kind::Delay { ms, .. } => Some(ms),
                _ => None,
            };
            (!local.is_disjoint(&between) || !local.is_disjoint(&and)).then_some(CallFault {
                fault: fault.id,
                ends_at: fault.ends_at,
                between,
                and,
                delay_ms,
            })
        })
        .collect())
}

// What the sequencer of `ledger` does to its replicas.
pub(crate) fn replica_faults(
    connection: &Connection,
    ledger: LedgerId,
) -> Result<Vec<ReplicaFault>> {
    Ok(active(connection)?
        .into_iter()
        .filter_map(|fault| match (&fault.reach, &fault.spec.kind) {
            (Reach::Ledger { ledger: reached }, Kind::LedgerReplica { node, ms, .. })
                if *reached == ledger =>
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

#[cfg(test)]
mod tests;
