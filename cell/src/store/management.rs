//! Durable management grants do not replace application intent or observations.

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, io, num::NonZeroU64};

use super::{ControllerStore, Resource, StoreError, WorkerJournal};
use crate::{
    domain::{
        AttemptId, CleanupState, DesiredState, Instance, InstanceId, NodeId, ObservedState,
        RequestId, WorkerRecord,
    },
    execution::Command,
    node::{Capability, Inspection},
    remote_management::{self as protocol, Desired, Intent, Observation, State},
};

/// Accepted controller ownership and the last verified worker fact.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Lease {
    /// Worker authorized to own this helper.
    pub node: NodeId,
    /// Immutable helper identity and monotonic close intent.
    pub intent: Intent,
    /// Original action, retained for receipt and attachment authorization.
    pub action: cell_protocol::copy::Action,
    /// Last accepted worker fact.
    pub state: State,
    /// First command carrying the grant.
    pub command: Option<NonZeroU64>,
}

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS remote_management(id TEXT PRIMARY KEY,
            instance TEXT NOT NULL REFERENCES instances(id),record TEXT NOT NULL);
         CREATE INDEX IF NOT EXISTS remote_management_live ON remote_management(instance)
            WHERE json_extract(record,'$.state.kind') <> 'released';
         CREATE INDEX IF NOT EXISTS remote_management_request ON remote_management(
            instance,json_extract(record,'$.intent.request'));
         CREATE INDEX IF NOT EXISTS remote_management_node ON remote_management(
            json_extract(record,'$.node')) WHERE json_extract(record,'$.state.kind') <> 'released';",
    )?;
    Ok(())
}

fn leases(connection: &Connection, instance: Option<InstanceId>) -> Result<Vec<Lease>, StoreError> {
    let mut query = connection.prepare("SELECT record FROM remote_management WHERE
        json_extract(record,'$.state.kind') <> 'released' AND (?1 IS NULL OR instance=?1) ORDER BY rowid")?;
    query
        .query_map([instance.map(|id| id.to_string())], |row| {
            row.get::<_, String>(0)
        })?
        .map(|row| Ok(serde_json::from_str(&row?)?))
        .collect()
}

pub(super) fn busy(connection: &Connection, instance: InstanceId) -> Result<bool, StoreError> {
    Ok(leases(connection, Some(instance))?
        .iter()
        .any(|lease| !lease.state.terminated()))
}

pub(super) fn intents(
    connection: &Connection,
    instance: InstanceId,
) -> Result<Vec<Intent>, StoreError> {
    Ok(leases(connection, Some(instance))?
        .into_iter()
        .map(|lease| lease.intent)
        .collect())
}

pub(super) fn publish(
    connection: &super::authority::Transaction<'_>,
    instance: InstanceId,
    sequence: NonZeroU64,
) -> Result<(), StoreError> {
    for mut lease in leases(connection, Some(instance))? {
        if lease.command.is_none() {
            lease.command = Some(sequence);
            save(connection, &lease)?;
        }
    }
    Ok(())
}

fn save(connection: &super::authority::Transaction<'_>, lease: &Lease) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO remote_management VALUES(?1,?2,?3) ON CONFLICT(id) DO UPDATE
        SET record=excluded.record",
        params![
            lease.intent.id.to_string(),
            lease.intent.instance.to_string(),
            serde_json::to_string(lease)?
        ],
    )?;
    Ok(())
}

pub(super) fn validate_observations(
    connection: &Connection,
    node: NodeId,
    instance: InstanceId,
    command: NonZeroU64,
    incoming: &[Observation],
) -> Result<Vec<Lease>, StoreError> {
    if incoming.len() > protocol::CAPACITY {
        return Err(StoreError::Conflict(
            "too many management observations".into(),
        ));
    }
    let mut ids = HashSet::new();
    let mut planned = Vec::new();
    for observation in incoming {
        if !ids.insert(observation.id) {
            return Err(StoreError::Conflict("duplicate management proof".into()));
        }
        let record: String = connection
            .query_row(
                "SELECT record FROM remote_management WHERE id=?1 AND instance=?2",
                params![observation.id.to_string(), instance.to_string()],
                |row| row.get(0),
            )
            .optional()?
            .ok_or_else(|| {
                StoreError::Conflict("management proof has no controller grant".into())
            })?;
        let mut lease: Lease = serde_json::from_str(&record)?;
        if lease.node != node || lease.command.is_none_or(|granted| command < granted) {
            return Err(StoreError::Conflict(
                "management proof belongs to another node or precedes its grant".into(),
            ));
        }
        observation.validate(&lease.intent)?;
        if !lease.state.advances(&observation.state) {
            return Err(StoreError::Conflict(
                "management proof moves backwards or changes a retained result".into(),
            ));
        }
        if let Some(receipt) = observation.state.receipt()
            && let cell_protocol::copy::Action::Upload { identity, .. } = &lease.action
            && receipt.identity != *identity
        {
            return Err(StoreError::Conflict(
                "management upload receipt differs from its granted contents".into(),
            ));
        }
        lease.state = observation.state.clone();
        planned.push(lease);
    }
    Ok(planned)
}

pub(super) fn apply_observations(
    connection: &super::authority::Transaction<'_>,
    planned: &[Lease],
) -> Result<(), StoreError> {
    for lease in planned {
        save(connection, lease)?;
    }
    Ok(())
}

/// Additional memory and scratch beyond the retained application reservations.
pub(crate) fn reservations(
    connection: &Connection,
    node: NodeId,
    report: &Inspection,
) -> Result<(u64, u64), StoreError> {
    let mut memory = 0_u64;
    let mut disk = 0_u64;
    for lease in leases(connection, None)?
        .into_iter()
        .filter(|lease| lease.node == node)
    {
        disk = disk.saturating_add(lease.intent.temporary_bytes);
        if !lease.state.terminated() {
            let parent = super::find_instance(connection, lease.intent.instance)?;
            memory = memory.saturating_add(memory_delta(&parent, report));
        }
    }
    Ok((memory, disk))
}

fn memory_delta(parent: &Instance, report: &Inspection) -> u64 {
    let overhead = report.scheduling.as_ref().map_or(128, |s| s.overhead_mib);
    let helper = u64::from(protocol::MEMORY_MIB).saturating_add(overhead);
    let application = u64::from(parent.spec.resources.memory_mib)
        .saturating_add(overhead)
        .saturating_add(if parent.spec.egress.public() {
            report
                .scheduling
                .as_ref()
                .map_or(256, |s| s.public_egress_mib)
        } else {
            0
        });
    helper.saturating_sub(application)
}

fn admit(
    connection: &Connection,
    parent: &Instance,
    report: &Inspection,
    bytes: u64,
) -> Result<(), StoreError> {
    let node = parent
        .worker
        .ok_or_else(|| StoreError::Conflict("management requires an assigned worker".into()))?;
    if report.id != node
        || !report.has(Capability::Management)
        || !report.has(Capability::Execution)
    {
        return Err(StoreError::Conflict(
            "worker does not support durable management intent".into(),
        ));
    }
    let (mut memory, mut disk) = reservations(connection, node, report)?;
    let overhead = report.scheduling.as_ref().map_or(128, |s| s.overhead_mib);
    let public = report
        .scheduling
        .as_ref()
        .map_or(256, |s| s.public_egress_mib);
    let mut query = connection.prepare(
        "SELECT record FROM instances WHERE json_extract(record,'$.worker')=?1
        AND json_extract(record,'$.observed.kind')<>'removed'",
    )?;
    for row in query.query_map([node.to_string()], |row| row.get::<_, String>(0))? {
        let instance: Instance = serde_json::from_str(&row?)?;
        memory = memory.saturating_add(
            u64::from(instance.spec.resources.memory_mib)
                .saturating_add(overhead)
                .saturating_add(if instance.spec.egress.public() {
                    public
                } else {
                    0
                }),
        );
        disk = disk.saturating_add(u64::from(instance.spec.resources.writable_mib) * 1024 * 1024);
    }
    let extra = memory_delta(parent, report);
    // The helper replaces a stopped application. It needs no additional CPU.
    // An existing manual overcommit cannot make zero extra memory unavailable.
    if extra > 0
        && (extra
            > report
                .capacity
                .memory_total_mib
                .saturating_sub(512)
                .saturating_sub(memory)
            || u64::from(protocol::MEMORY_MIB).saturating_add(overhead)
                > report.capacity.memory_available_mib.saturating_sub(512))
        || bytes
            > report
                .capacity
                .storage_available_bytes
                .saturating_sub(512 * 1024 * 1024)
                .saturating_sub(disk)
    {
        return Err(StoreError::Busy(
            "worker has no unreserved management memory or scratch capacity",
        ));
    }
    Ok(())
}

impl ControllerStore {
    /// Inspect the original grant, including a retained terminal receipt.
    pub fn management_lease(&self, id: AttemptId) -> Result<Lease, StoreError> {
        let record: String = self
            .connection
            .query_row(
                "SELECT record FROM remote_management WHERE id=?1",
                [id.to_string()],
                |row| row.get(0),
            )
            .optional()?
            .ok_or_else(|| StoreError::not_found(Resource::Instance, id.to_string()))?;
        Ok(serde_json::from_str(&record)?)
    }

    /// Atomically reserve a stopped disk, bind an upload, and create cleanup intent.
    /// Callers must authenticate and check freshness of the supplied worker report.
    pub fn begin_management(
        &mut self,
        request: &protocol::Request,
        report: &Inspection,
    ) -> Result<Lease, StoreError> {
        cell_files::validate_copy_action(&request.action)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let parent = super::find_instance(&tx, request.instance)?;
        if parent.attempt != request.expected_attempt {
            return Err(StoreError::Conflict(
                "management application attempt changed".into(),
            ));
        }
        let node = parent
            .worker
            .ok_or_else(|| StoreError::Conflict("management requires an assigned worker".into()))?;
        if parent.desired != DesiredState::Stopped
            || !matches!(
                parent.observed,
                ObservedState::Stopped { .. } | ObservedState::Failed { .. }
            )
            || !super::dispatch::terminated(&tx, &parent)?
        {
            return Err(StoreError::Conflict(
                "management requires confirmed application termination".into(),
            ));
        }
        let existing = leases(&tx, None)?;
        for lease in &existing {
            if lease.intent.instance == parent.id
                && lease.intent.request == request.request
                && lease.action != request.action
            {
                return Err(StoreError::Conflict(
                    "copy request ID was already bound to different contents or destination".into(),
                ));
            }
            if lease.intent.instance == parent.id && !lease.state.terminated() {
                return if lease.intent.request == request.request
                    && lease.action == request.action
                    && lease.intent.desired == Desired::Open
                    && request.now_ms < lease.intent.expires_ms
                {
                    Ok(lease.clone())
                } else {
                    Err(StoreError::Busy(
                        "instance has an active management operation",
                    ))
                };
            }
        }
        if existing.iter().filter(|lease| lease.node == node).count() >= protocol::CAPACITY {
            return Err(StoreError::Busy("worker management capacity is full"));
        }
        let intent = Intent {
            id: AttemptId::new(),
            instance: parent.id,
            source_attempt: parent.attempt,
            request: request.request,
            action_digest: protocol::action_digest(&request.action)?,
            created_ms: request.now_ms,
            expires_ms: request
                .now_ms
                .checked_add(cell_protocol::copy::DEADLINE_SECS * 1000)
                .ok_or_else(|| StoreError::Conflict("management expiry overflow".into()))?,
            runtime_image: request.runtime_image.clone(),
            temporary_bytes: request.temporary_bytes,
            desired: Desired::Open,
        };
        intent.validate()?;
        admit(&tx, &parent, report, request.temporary_bytes)?;
        if matches!(request.action, cell_protocol::copy::Action::Upload { .. }) {
            super::bind_copy_in(&tx, request.request, parent.id, &request.action)?;
        }
        let lease = Lease {
            node,
            intent,
            action: request.action.clone(),
            state: State::Reserved,
            command: None,
        };
        save(&tx, &lease)?;
        tx.commit()?;
        Ok(lease)
    }

    /// Closing is durable and cannot be reversed by an attachment retry.
    pub fn close_management(&mut self, id: AttemptId) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let record: String = tx.query_row(
            "SELECT record FROM remote_management WHERE id=?1",
            [id.to_string()],
            |row| row.get(0),
        )?;
        let mut lease: Lease = serde_json::from_str(&record)?;
        lease.intent.desired = Desired::Closed;
        save(&tx, &lease)?;
        tx.commit()?;
        Ok(())
    }

    /// Expiry requests cleanup; it never invents termination or extends a grant.
    pub fn expire_management(&mut self, now_ms: u64) -> Result<(), StoreError> {
        let expired: bool = self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM remote_management WHERE
            json_extract(record,'$.state.kind')<>'released' AND
            json_extract(record,'$.intent.desired')='open' AND
            json_extract(record,'$.intent.expires_ms')<=?1)",
            [i64::try_from(now_ms)
                .map_err(|_| StoreError::Conflict("management clock overflow".into()))?],
            |row| row.get(0),
        )?;
        if !expired {
            return Ok(());
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        for mut lease in leases(&tx, None)? {
            if lease.intent.desired == Desired::Open && now_ms >= lease.intent.expires_ms {
                lease.intent.desired = Desired::Closed;
                save(&tx, &lease)?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// The authenticated worker has accepted a command carrying this grant.
    pub fn management_accepted(&self, id: AttemptId) -> Result<bool, StoreError> {
        let lease = self.management_lease(id)?;
        let accepted: Option<i64> = self
            .connection
            .query_row(
                "SELECT json_extract(record,'$.accepted.sequence') FROM
            execution_channels WHERE node=?1",
                [lease.node.to_string()],
                |row| row.get(0),
            )
            .optional()?
            .flatten();
        Ok(lease.command.is_some_and(|issued| {
            accepted
                .is_some_and(|accepted| accepted >= i64::try_from(issued.get()).unwrap_or(i64::MAX))
        }))
    }

    /// Verified successful upload replay needs no live helper or attachment.
    pub fn cached_management_upload(
        &self,
        instance: InstanceId,
        request: RequestId,
        action: &cell_protocol::copy::Action,
    ) -> Result<Option<cell_protocol::copy::Receipt>, StoreError> {
        if !matches!(action, cell_protocol::copy::Action::Upload { .. }) {
            return Ok(None);
        }
        let mut query = self.connection.prepare(
            "SELECT record FROM remote_management WHERE instance=?1 AND
            json_extract(record,'$.intent.request')=?2 ORDER BY rowid DESC",
        )?;
        for row in query.query_map(params![instance.to_string(), request.to_string()], |row| {
            row.get::<_, String>(0)
        })? {
            let lease: Lease = serde_json::from_str(&row?)?;
            if lease.action == *action
                && let State::Terminated {
                    error: None,
                    receipt: Some(receipt),
                }
                | State::Released {
                    error: None,
                    receipt: Some(receipt),
                } = lease.state
            {
                return Ok(Some(receipt));
            }
        }
        Ok(None)
    }

    /// Runtime variants stay pinned until management scratch and metadata release.
    pub fn management_images(&self) -> Result<Vec<String>, StoreError> {
        Ok(leases(&self.connection, None)?
            .into_iter()
            .filter_map(|lease| lease.intent.runtime_image)
            .collect())
    }
}

pub(super) fn check_worker_tables(connection: &Connection) -> Result<(), StoreError> {
    let exists: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE
        name='execution_management' AND type='table')",
        [],
        |row| row.get(0),
    )?;
    if !exists {
        return Err(StoreError::Conflict(
            "worker management projection is missing".into(),
        ));
    }
    if connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM execution_management WHERE
        json_type(record,'$.started') IS NULL OR json_type(record,'$.started')
        NOT IN ('true','false'))",
        [],
        |row| row.get::<_, bool>(0),
    )? {
        return Err(StoreError::Conflict(
            "worker management launch ownership is missing or invalid".into(),
        ));
    }
    Ok(())
}

pub(super) fn initialize_worker(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch("CREATE TABLE IF NOT EXISTS execution_management(id TEXT PRIMARY KEY,instance TEXT NOT NULL,record TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS execution_management_instance ON execution_management(instance);")?;
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct Local {
    pub intent: Intent,
    pub state: State,
    pub receipt: Option<cell_protocol::copy::Receipt>,
    pub confirmed: bool,
    pub started: bool,
}

pub(super) fn locals(
    connection: &Connection,
    instance: Option<InstanceId>,
) -> io::Result<Vec<Local>> {
    connection
        .prepare(
            "SELECT record FROM execution_management WHERE ?1 IS NULL OR instance=?1
        ORDER BY rowid",
        )
        .map_err(io::Error::other)?
        .query_map([instance.map(|id| id.to_string())], |row| {
            row.get::<_, String>(0)
        })
        .map_err(io::Error::other)?
        .map(|row| serde_json::from_str(&row.map_err(io::Error::other)?).map_err(io::Error::from))
        .collect()
}

pub(super) fn save_local(connection: &Connection, value: &Local) -> io::Result<()> {
    connection
        .execute(
            "INSERT INTO execution_management VALUES(?1,?2,?3) ON CONFLICT(id) DO
        UPDATE SET record=excluded.record",
            params![
                value.intent.id.to_string(),
                value.intent.instance.to_string(),
                serde_json::to_string(value)?
            ],
        )
        .map_err(io::Error::other)?;
    Ok(())
}

pub(super) fn worker_observations(
    connection: &Connection,
    instance: InstanceId,
) -> io::Result<Vec<Observation>> {
    Ok(locals(connection, Some(instance))?
        .into_iter()
        .map(|value| Observation {
            id: value.intent.id,
            state: value.state,
        })
        .collect())
}

pub(super) fn accept(connection: &Connection, command: &Command) -> io::Result<()> {
    let parent = &command.instance;
    let fail = |message: &str| io::Error::new(io::ErrorKind::InvalidData, message);
    let previous = locals(connection, Some(parent.id))?;
    let mut ids = HashSet::new();
    if command.management.len() > protocol::CAPACITY {
        return Err(fail("too many management intents"));
    }
    for incoming in &command.management {
        incoming.validate()?;
        if incoming.instance != parent.id || !ids.insert(incoming.id) {
            return Err(fail("management grant has duplicate or foreign ownership"));
        }
        if let Some(old) = previous.iter().find(|old| old.intent.id == incoming.id) {
            if !old.intent.accepts(incoming) {
                return Err(fail(
                    "management grant changed immutable identity or reopened",
                ));
            }
            if !old.state.terminated()
                && (parent.desired != DesiredState::Stopped
                    || parent.attempt != incoming.source_attempt)
            {
                return Err(fail(
                    "application command conflicts with an active management owner",
                ));
            }
        } else {
            let collision:bool=connection.query_row("SELECT EXISTS(SELECT 1 FROM execution_attempts WHERE attempt=?1)
                OR EXISTS(SELECT 1 FROM attempts WHERE id=?1) OR EXISTS(SELECT 1 FROM execution_retired_attempts WHERE attempt=?1)
                OR EXISTS(SELECT 1 FROM execution_management WHERE id=?1)", [incoming.id.to_string()],|row|row.get(0)).map_err(io::Error::other)?;
            let proof: Option<String> = connection
                .query_row(
                    "SELECT record FROM attempts WHERE id=?1",
                    [incoming.source_attempt.to_string()],
                    |row| row.get(0),
                )
                .optional()
                .map_err(io::Error::other)?;
            let proof: Option<WorkerRecord> =
                proof.map(|row| serde_json::from_str(&row)).transpose()?;
            if collision
                || command
                    .attempts
                    .iter()
                    .any(|attempt| attempt.id == incoming.id)
                || parent.desired != DesiredState::Stopped
                || parent.attempt != incoming.source_attempt
                || !matches!(
                    parent.observed,
                    ObservedState::Stopped { .. } | ObservedState::Failed { .. }
                )
                || proof.is_none_or(|proof| {
                    proof.instance != parent.id || proof.cleanup == CleanupState::Pending
                })
            {
                return Err(fail(
                    "management grant lacks exclusive stopped application ownership",
                ));
            }
        }
    }
    let dropped = previous
        .iter()
        .filter(|old| !ids.contains(&old.intent.id))
        .count();
    let added = command
        .management
        .iter()
        .filter(|incoming| !previous.iter().any(|old| old.intent.id == incoming.id))
        .count();
    if locals(connection, None)?
        .len()
        .saturating_sub(dropped)
        .saturating_add(added)
        > protocol::CAPACITY
    {
        return Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "worker management capacity is full",
        ));
    }
    let live = command
        .management
        .iter()
        .filter(|incoming| {
            previous
                .iter()
                .find(|old| old.intent.id == incoming.id)
                .is_none_or(|old| !old.state.terminated())
        })
        .count();
    if live > 1 {
        return Err(fail("instance has more than one active management owner"));
    }
    for old in &previous {
        if !ids.contains(&old.intent.id) {
            if !old.state.released() || !old.confirmed {
                return Err(fail(
                    "command drops management ownership before acknowledged scratch release",
                ));
            }
            connection
                .execute(
                    "INSERT OR IGNORE INTO execution_retired_attempts VALUES(?1,?2)",
                    params![old.intent.id.to_string(), parent.id.to_string()],
                )
                .map_err(io::Error::other)?;
            connection
                .execute(
                    "DELETE FROM execution_management WHERE id=?1",
                    [old.intent.id.to_string()],
                )
                .map_err(io::Error::other)?;
        }
    }
    for incoming in &command.management {
        let mut local = previous
            .iter()
            .find(|old| old.intent.id == incoming.id)
            .cloned()
            .unwrap_or_else(|| Local {
                intent: incoming.clone(),
                state: State::Reserved,
                receipt: None,
                confirmed: false,
                started: false,
            });
        local.intent = incoming.clone();
        save_local(connection, &local)?;
    }
    Ok(())
}

pub(super) fn confirmed(connection: &Connection, instance: InstanceId) -> io::Result<()> {
    for mut value in locals(connection, Some(instance))? {
        value.confirmed = true;
        save_local(connection, &value)?;
    }
    Ok(())
}

impl WorkerJournal {
    /// Persist launch ownership after publishing job metadata, before any launcher.
    pub(crate) fn start_management(&mut self, id: AttemptId) -> io::Result<()> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(io::Error::other)?;
        let mut local = locals(&tx, None)?
            .into_iter()
            .find(|local| local.intent.id == id)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "management intent not found")
            })?;
        if local.state.terminated() {
            return Err(io::Error::other(
                "terminated management identity cannot launch",
            ));
        }
        if local.started {
            return Ok(());
        }
        local.started = true;
        save_local(&tx, &local)?;
        tx.commit().map_err(io::Error::other)
    }

    pub(crate) fn management_started(&self, id: AttemptId) -> io::Result<bool> {
        locals(&self.connection, None)?
            .into_iter()
            .find(|local| local.intent.id == id)
            .map(|local| local.started)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "management intent not found"))
    }

    pub(crate) fn management_receipt(
        &self,
        id: AttemptId,
    ) -> io::Result<Option<cell_protocol::copy::Receipt>> {
        locals(&self.connection, None)?
            .into_iter()
            .find(|local| local.intent.id == id)
            .map(|local| local.receipt)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "management intent not found"))
    }

    /// Accepted descriptors, used by the worker actor to close expired or abandoned jobs.
    pub fn management_intents(&self) -> io::Result<Vec<Intent>> {
        Ok(locals(&self.connection, None)?
            .into_iter()
            .map(|local| local.intent)
            .collect())
    }

    /// Record a verified receipt before stopping the helper. It is not yet a
    /// successful public result: termination and its controller ACK remain required.
    pub fn record_management_receipt(
        &mut self,
        id: AttemptId,
        receipt: &cell_protocol::copy::Receipt,
    ) -> io::Result<()> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(io::Error::other)?;
        let mut local = locals(&tx, None)?
            .into_iter()
            .find(|local| local.intent.id == id)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "management intent not found")
            })?;
        Observation {
            id,
            state: State::Terminated {
                error: None,
                receipt: Some(receipt.clone()),
            },
        }
        .validate(&local.intent)?;
        if local.state.terminated() && local.state.receipt() == Some(receipt) {
            return Ok(());
        }
        if local.state.terminated()
            || local
                .receipt
                .as_ref()
                .is_some_and(|original| original != receipt)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "management receipt is already final or differs",
            ));
        }
        local.receipt = Some(receipt.clone());
        save_local(&tx, &local)?;
        tx.commit().map_err(io::Error::other)
    }

    /// Record a monotonic runtime fact and publish it with the parent's outbox.
    /// A terminal fact must come from actual helper termination and disk cleanup.
    pub fn observe_management(&mut self, observation: &Observation) -> io::Result<()> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(io::Error::other)?;
        let mut local = locals(&tx, None)?
            .into_iter()
            .find(|local| local.intent.id == observation.id)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "management intent not found")
            })?;
        observation.validate(&local.intent)?;
        if !local.state.advances(&observation.state)
            || observation.state.terminated()
                && observation.state.receipt() != local.receipt.as_ref()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "management fact regresses or changes the saved receipt",
            ));
        }
        if local.state == observation.state {
            return Ok(());
        }
        local.state = observation.state.clone();
        local.confirmed = false;
        save_local(&tx, &local)?;
        let mut parent = super::execution::intent(&tx, local.intent.instance)?;
        parent.observation = super::execution::next(parent.observation)?;
        super::execution::save(&tx, &parent)?;
        tx.commit().map_err(io::Error::other)
    }

    /// The exact cumulative terminal fact has been acknowledged by the controller.
    pub fn management_confirmed(&self, id: AttemptId) -> io::Result<bool> {
        Ok(locals(&self.connection, None)?
            .into_iter()
            .find(|local| local.intent.id == id)
            .is_some_and(|local| local.confirmed && local.state.terminated()))
    }
    /// Accepted helper descriptors and their durable cumulative worker facts.
    pub fn management_observations(&self, instance: InstanceId) -> io::Result<Vec<Observation>> {
        worker_observations(&self.connection, instance)
    }

    /// Whether an accepted helper still excludes application disk ownership.
    pub fn management_busy(&self, instance: InstanceId) -> io::Result<bool> {
        Ok(locals(&self.connection, Some(instance))?
            .iter()
            .any(|value| !value.state.terminated()))
    }
}

#[cfg(test)]
mod tests;
