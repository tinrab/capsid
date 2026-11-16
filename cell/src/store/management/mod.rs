use std::{collections::HashSet, num::NonZeroU64};

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use super::{ControllerStore, Resource, StoreError, Transactions, WorkerJournal, records};
use crate::{
    domain::{AttemptId, DesiredState, Instance, InstanceId, NodeId, ObservedState, RequestId},
    execution::Command,
    node::{Capability, Inspection},
    remote_management::{self as protocol, Desired, Intent, Observation, State},
    worker::{CleanupState, WorkerRecord},
};

const LEASES: &str = "
    SELECT record FROM remote_management
    WHERE json_extract(record, '$.state.kind') <> 'released' AND (?1 IS NULL OR instance = ?1)
    ORDER BY rowid";

const SAVE_LEASE: &str = "
    INSERT INTO remote_management VALUES (?1, ?2, ?3)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const NODE_INSTANCES: &str = "
    SELECT record FROM instances
    WHERE json_extract(record, '$.worker') = ?1
    AND json_extract(record, '$.observed.kind') <> 'removed'";

const EXPIRED_LEASES: &str = "
    SELECT EXISTS(
        SELECT 1 FROM remote_management
        WHERE json_extract(record, '$.state.kind') <> 'released'
        AND json_extract(record, '$.intent.desired') = 'open'
        AND json_extract(record, '$.intent.expires_ms') <= ?1
    )";

const ACCEPTED_SEQUENCE: &str = "
    SELECT json_extract(record, '$.accepted.sequence') FROM execution_channels WHERE node = ?1";

const REQUEST_LEASES: &str = "
    SELECT record FROM remote_management
    WHERE instance = ?1 AND json_extract(record, '$.intent.request') = ?2
    ORDER BY rowid DESC";

const WORKER_TABLES: &str = "
    SELECT EXISTS(
        SELECT 1 FROM sqlite_schema WHERE name = 'execution_management' AND type = 'table'
    )";

const INVALID_LAUNCH_OWNERSHIP: &str = "
    SELECT EXISTS(
        SELECT 1 FROM execution_management
        WHERE json_type(record, '$.started') IS NULL
        OR json_type(record, '$.started') NOT IN ('true', 'false')
    )";

const LOCALS: &str = "
    SELECT record FROM execution_management WHERE ?1 IS NULL OR instance = ?1 ORDER BY rowid";

const SAVE_LOCAL: &str = "
    INSERT INTO execution_management VALUES (?1, ?2, ?3)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const ATTEMPT_COLLISION: &str = "
    SELECT EXISTS(SELECT 1 FROM execution_attempts WHERE attempt = ?1)
    OR EXISTS(SELECT 1 FROM attempts WHERE id = ?1)
    OR EXISTS(SELECT 1 FROM execution_retired_attempts WHERE attempt = ?1)
    OR EXISTS(SELECT 1 FROM execution_management WHERE id = ?1)";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Lease {
    pub node: NodeId,

    pub intent: Intent,

    pub action: cell_protocol::copy::Action,

    pub state: State,

    pub command: Option<NonZeroU64>,
}

pub(crate) fn initialize(connection: &Connection) -> Result<(), StoreError> {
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
    records::list(connection, LEASES, [instance])
}

pub(crate) fn busy(connection: &Connection, instance: InstanceId) -> Result<bool, StoreError> {
    Ok(leases(connection, Some(instance))?
        .iter()
        .any(|lease| !lease.state.terminated()))
}

pub(crate) fn intents(
    connection: &Connection,
    instance: InstanceId,
) -> Result<Vec<Intent>, StoreError> {
    Ok(leases(connection, Some(instance))?
        .into_iter()
        .map(|lease| lease.intent)
        .collect())
}

pub(crate) fn publish(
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
        SAVE_LEASE,
        params![
            lease.intent.id,
            lease.intent.instance,
            records::encode(lease)?
        ],
    )?;
    Ok(())
}

pub(crate) fn validate_observations(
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

        let mut lease: Lease = records::get(
            connection,
            "SELECT record FROM remote_management WHERE id = ?1 AND instance = ?2",
            params![observation.id, instance],
        )?
        .ok_or_else(|| StoreError::Conflict("management proof has no controller grant".into()))?;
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

pub(crate) fn apply_observations(
    connection: &super::authority::Transaction<'_>,
    planned: &[Lease],
) -> Result<(), StoreError> {
    for lease in planned {
        save(connection, lease)?;
    }
    Ok(())
}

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
    let instances: Vec<Instance> = records::list(connection, NODE_INSTANCES, [node])?;
    for instance in instances {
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
    pub fn management_lease(&self, id: AttemptId) -> Result<Lease, StoreError> {
        records::find(
            &self.connection,
            "SELECT record FROM remote_management WHERE id = ?1",
            [id],
            Resource::Instance,
            id,
        )
    }

    pub fn begin_management(
        &mut self,
        request: &protocol::Request,
        report: &Inspection,
    ) -> Result<Lease, StoreError> {
        request.action.validate()?;
        let tx = self.connection.write()?;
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
                .checked_add(cell_protocol::copy::DEADLINE.as_millis() as u64)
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

    pub fn close_management(&mut self, id: AttemptId) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut lease: Lease = records::get(
            &tx,
            "SELECT record FROM remote_management WHERE id = ?1",
            [id],
        )?
        .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
        lease.intent.desired = Desired::Closed;
        save(&tx, &lease)?;
        tx.commit()?;
        Ok(())
    }

    pub fn expire_management(&mut self, now_ms: u64) -> Result<(), StoreError> {
        let now = i64::try_from(now_ms)
            .map_err(|_| StoreError::Conflict("management clock overflow".into()))?;
        if !records::exists(&self.connection, EXPIRED_LEASES, [now])? {
            return Ok(());
        }

        let tx = self.connection.write()?;
        for mut lease in leases(&tx, None)? {
            if lease.intent.desired == Desired::Open && now_ms >= lease.intent.expires_ms {
                lease.intent.desired = Desired::Closed;
                save(&tx, &lease)?;
            }
        }

        tx.commit()?;
        Ok(())
    }

    pub fn management_accepted(&self, id: AttemptId) -> Result<bool, StoreError> {
        let lease = self.management_lease(id)?;
        let accepted: Option<i64> = self
            .connection
            .query_row(ACCEPTED_SEQUENCE, [lease.node], |row| row.get(0))
            .optional()?
            .flatten();
        Ok(lease.command.is_some_and(|issued| {
            accepted
                .is_some_and(|accepted| accepted >= i64::try_from(issued.get()).unwrap_or(i64::MAX))
        }))
    }

    pub fn cached_management_upload(
        &self,
        instance: InstanceId,
        request: RequestId,
        action: &cell_protocol::copy::Action,
    ) -> Result<Option<cell_protocol::copy::Receipt>, StoreError> {
        if !matches!(action, cell_protocol::copy::Action::Upload { .. }) {
            return Ok(None);
        }

        let leases: Vec<Lease> =
            records::list(&self.connection, REQUEST_LEASES, params![instance, request])?;
        for lease in leases {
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

    pub fn management_images(&self) -> Result<Vec<String>, StoreError> {
        Ok(leases(&self.connection, None)?
            .into_iter()
            .filter_map(|lease| lease.intent.runtime_image)
            .collect())
    }
}

pub(crate) fn check_worker_tables(connection: &Connection) -> Result<(), StoreError> {
    if !records::exists(connection, WORKER_TABLES, [])? {
        return Err(StoreError::Conflict(
            "worker management projection is missing".into(),
        ));
    }

    if records::exists(connection, INVALID_LAUNCH_OWNERSHIP, [])? {
        return Err(StoreError::Conflict(
            "worker management launch ownership is missing or invalid".into(),
        ));
    }
    Ok(())
}

pub(crate) fn initialize_worker(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch("CREATE TABLE IF NOT EXISTS execution_management(id TEXT PRIMARY KEY,instance TEXT NOT NULL,record TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS execution_management_instance ON execution_management(instance);")?;
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Local {
    pub intent: Intent,
    pub state: State,
    pub receipt: Option<cell_protocol::copy::Receipt>,
    pub confirmed: bool,
    pub started: bool,
}

pub(crate) fn locals(
    connection: &Connection,
    instance: Option<InstanceId>,
) -> Result<Vec<Local>, StoreError> {
    records::list(connection, LOCALS, [instance])
}

fn find_local(connection: &Connection, id: AttemptId) -> Result<Local, StoreError> {
    locals(connection, None)?
        .into_iter()
        .find(|local| local.intent.id == id)
        .ok_or_else(|| StoreError::not_found(Resource::ManagementIntent, id.to_string()))
}

pub(crate) fn save_local(connection: &Connection, value: &Local) -> Result<(), StoreError> {
    connection.execute(
        SAVE_LOCAL,
        params![
            value.intent.id,
            value.intent.instance,
            records::encode(value)?
        ],
    )?;
    Ok(())
}

pub(crate) fn worker_observations(
    connection: &Connection,
    instance: InstanceId,
) -> Result<Vec<Observation>, StoreError> {
    Ok(locals(connection, Some(instance))?
        .into_iter()
        .map(|value| Observation {
            id: value.intent.id,
            state: value.state,
        })
        .collect())
}

pub(crate) fn accept(connection: &Connection, command: &Command) -> Result<(), StoreError> {
    let parent = &command.instance;
    let fail = |message: &'static str| StoreError::invalid(message);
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
            let collision = records::exists(connection, ATTEMPT_COLLISION, [incoming.id])?;
            let proof: Option<WorkerRecord> = records::get(
                connection,
                "SELECT record FROM attempts WHERE id = ?1",
                [incoming.source_attempt],
            )?;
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
        return Err(StoreError::Busy("worker management capacity is full"));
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

            connection.execute(
                "INSERT OR IGNORE INTO execution_retired_attempts VALUES (?1, ?2)",
                params![old.intent.id, parent.id],
            )?;
            connection.execute(
                "DELETE FROM execution_management WHERE id = ?1",
                [old.intent.id],
            )?;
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

pub(crate) fn confirmed(connection: &Connection, instance: InstanceId) -> Result<(), StoreError> {
    for mut value in locals(connection, Some(instance))? {
        value.confirmed = true;
        save_local(connection, &value)?;
    }
    Ok(())
}

impl WorkerJournal {
    pub(crate) fn start_management(&mut self, id: AttemptId) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut local = find_local(&tx, id)?;
        if local.state.terminated() {
            return Err(StoreError::Conflict(
                "terminated management identity cannot launch".into(),
            ));
        }

        if local.started {
            return Ok(());
        }

        local.started = true;
        save_local(&tx, &local)?;
        Ok(tx.commit()?)
    }

    pub(crate) fn management_started(&self, id: AttemptId) -> Result<bool, StoreError> {
        Ok(find_local(&self.connection, id)?.started)
    }

    pub(crate) fn management_receipt(
        &self,
        id: AttemptId,
    ) -> Result<Option<cell_protocol::copy::Receipt>, StoreError> {
        Ok(find_local(&self.connection, id)?.receipt)
    }

    pub fn management_intents(&self) -> Result<Vec<Intent>, StoreError> {
        Ok(locals(&self.connection, None)?
            .into_iter()
            .map(|local| local.intent)
            .collect())
    }

    pub fn record_management_receipt(
        &mut self,
        id: AttemptId,
        receipt: &cell_protocol::copy::Receipt,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut local = find_local(&tx, id)?;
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
            return Err(StoreError::invalid(
                "management receipt is already final or differs",
            ));
        }

        local.receipt = Some(receipt.clone());
        save_local(&tx, &local)?;
        Ok(tx.commit()?)
    }

    pub fn observe_management(&mut self, observation: &Observation) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut local = find_local(&tx, observation.id)?;
        observation.validate(&local.intent)?;
        if !local.state.advances(&observation.state)
            || observation.state.terminated()
                && observation.state.receipt() != local.receipt.as_ref()
        {
            return Err(StoreError::invalid(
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
        Ok(tx.commit()?)
    }

    pub fn management_confirmed(&self, id: AttemptId) -> Result<bool, StoreError> {
        Ok(locals(&self.connection, None)?
            .into_iter()
            .find(|local| local.intent.id == id)
            .is_some_and(|local| local.confirmed && local.state.terminated()))
    }

    pub fn management_observations(
        &self,
        instance: InstanceId,
    ) -> Result<Vec<Observation>, StoreError> {
        worker_observations(&self.connection, instance)
    }

    pub fn management_busy(&self, instance: InstanceId) -> Result<bool, StoreError> {
        Ok(locals(&self.connection, Some(instance))?
            .iter()
            .any(|value| !value.state.terminated()))
    }
}

#[cfg(test)]
mod tests;
