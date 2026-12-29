use std::{collections::HashSet, num::NonZeroU64};

use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, NodeId, RequestId, Valid, Validate,
    management::{self as protocol, Desired, Intent, Observation, State},
    time::UnixMillis,
};
use capsid_placement::{
    node::{Capability, Report},
    reservation::Reservations,
};
use capsid_protocol::copy;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::controller::{
    ControllerStore, dispatch,
    instances::{self, bind_copy_in},
    placement,
};

const LIST_UNRELEASED_LEASES: &str = "
    SELECT record FROM remote_management
    WHERE state <> 'released' AND (?1 IS NULL OR instance = ?1)
    ORDER BY rowid";

const PUT_LEASE: &str = "
    INSERT INTO remote_management (id, instance, request, state, record)
    VALUES (?1, ?2, json_extract(?3, '$.intent.request_id'), json_extract(?3, '$.state.kind'), ?3)
    ON CONFLICT(id) DO UPDATE SET
        request = excluded.request,
        state = excluded.state,
        record = excluded.record";

const LEASE_EXPIRED: &str = "
    SELECT EXISTS(
        SELECT 1 FROM remote_management
        WHERE state <> 'released'
        AND json_extract(record, '$.intent.desired') = 'open'
        AND json_extract(record, '$.intent.expires_at') <= ?1
    )";

const ACCEPTED_SEQUENCE: &str = "
    SELECT json_extract(record, '$.accepted.sequence') FROM execution_channels WHERE node = ?1";

const LIST_REQUEST_LEASES: &str = "
    SELECT record FROM remote_management
    WHERE instance = ?1 AND request = ?2
    ORDER BY rowid DESC";

const INSTANCE_LEASE: &str = "SELECT record FROM remote_management WHERE id = ?1 AND instance = ?2";

const LEASE_BY_ID: &str = "SELECT record FROM remote_management WHERE id = ?1";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagementLease {
    pub node: NodeId,

    pub intent: Intent,

    pub action: copy::Action,

    pub state: State,

    pub command: Option<NonZeroU64>,
}

fn find(connection: &Connection, id: AttemptId) -> Result<ManagementLease> {
    records::find(
        connection,
        LEASE_BY_ID,
        [id],
        Resource::ManagementIntent,
        id,
    )
}

fn leases(connection: &Connection, instance: Option<InstanceId>) -> Result<Vec<ManagementLease>> {
    records::list(connection, LIST_UNRELEASED_LEASES, [instance])
}

pub(crate) fn busy(connection: &Connection, instance: InstanceId) -> Result<bool> {
    Ok(leases(connection, Some(instance))?
        .iter()
        .any(|lease| !lease.state.terminated()))
}

pub(crate) fn intents(connection: &Connection, instance: InstanceId) -> Result<Vec<Intent>> {
    Ok(leases(connection, Some(instance))?
        .into_iter()
        .map(|lease| lease.intent)
        .collect())
}

pub(crate) fn publish(
    connection: &Connection,
    instance: InstanceId,
    sequence: NonZeroU64,
) -> Result<()> {
    for mut lease in leases(connection, Some(instance))? {
        if lease.command.is_none() {
            lease.command = Some(sequence);
            put_lease(connection, &lease)?;
        }
    }
    Ok(())
}

fn put_lease(connection: &Connection, lease: &ManagementLease) -> Result<()> {
    records::execute(
        connection,
        PUT_LEASE,
        params![
            lease.intent.id,
            lease.intent.instance,
            records::encode(lease)?
        ],
    )?;
    Ok(())
}

pub(crate) fn observed_leases(
    connection: &Connection,
    node: NodeId,
    instance: InstanceId,
    command: NonZeroU64,
    incoming: &[Observation],
) -> Result<Vec<ManagementLease>> {
    if incoming.len() > protocol::MAX_JOBS {
        return Err(StoreError::conflict("too many management observations"));
    }

    let mut ids = HashSet::new();
    let mut planned = Vec::new();
    for observation in incoming {
        if !ids.insert(observation.id) {
            return Err(StoreError::conflict("duplicate management proof"));
        }

        let mut lease: ManagementLease = records::get(
            connection,
            INSTANCE_LEASE,
            params![observation.id, instance],
        )?
        .ok_or_else(|| StoreError::conflict("management proof has no controller grant"))?;
        if lease.node != node || lease.command.is_none_or(|granted| command < granted) {
            return Err(StoreError::conflict(
                "management proof belongs to another node or precedes its grant",
            ));
        }

        observation.check(&lease.intent)?;
        if !lease.state.advances(&observation.state) {
            return Err(StoreError::conflict(
                "management proof moves backwards or changes a retained result",
            ));
        }

        if let Some(receipt) = observation.state.receipt()
            && let copy::Action::Upload { identity, .. } = &lease.action
            && receipt.identity != *identity
        {
            return Err(StoreError::conflict(
                "management upload receipt differs from its granted contents",
            ));
        }

        lease.state = observation.state.clone();
        planned.push(lease);
    }
    Ok(planned)
}

pub(crate) fn apply_observations(
    connection: &Connection,
    planned: &[ManagementLease],
) -> Result<()> {
    for lease in planned {
        put_lease(connection, lease)?;
    }
    Ok(())
}

pub(crate) fn reservations(
    connection: &Connection,
    node: NodeId,
    report: &Report,
) -> Result<Reservations> {
    let mut reserved = Reservations::default();
    for lease in leases(connection, None)?
        .into_iter()
        .filter(|lease| lease.node == node)
    {
        reserved += Reservations {
            memory_mib: if lease.state.terminated() {
                0
            } else {
                helper_mib(report)
            },
            disk_bytes: copy::MAX_BYTES,
            ..Reservations::default()
        };
    }
    Ok(reserved)
}

// The helper that copies into a stopped instance, whose own memory its worker
// already has back.
fn helper_mib(report: &Report) -> u64 {
    u64::from(protocol::MEMORY_MIB).saturating_add(report.overhead_mib())
}

fn admit(connection: &Connection, node: NodeId, report: &Report) -> Result<()> {
    if report.id != node
        || !report.has(Capability::Management)
        || !report.has(Capability::Execution)
    {
        return Err(StoreError::conflict(
            "worker does not support durable management intent",
        ));
    }

    // The helper needs no CPU beside what the stopped application had.
    let committed = placement::committed(connection, node, report)?;
    let capacity = &report.capacity;
    let needed = Reservations {
        memory_mib: helper_mib(report),
        ..Reservations::default()
    };
    if capacity
        .room()
        .shortage(committed + needed, needed)
        .is_some()
        || !committed.fits_disk(capacity.storage_available_bytes, copy::MAX_BYTES)
    {
        return Err(StoreError::busy(
            "worker has no unreserved management memory or scratch capacity",
        ));
    }
    Ok(())
}

impl ControllerStore {
    pub fn management_busy(&self, instance: InstanceId) -> Result<bool> {
        busy(&self.connection, instance)
    }

    pub fn find_management_lease(&self, id: AttemptId) -> Result<ManagementLease> {
        find(&self.connection, id)
    }

    pub fn begin_management(
        &mut self,
        request: &Valid<protocol::Request>,
        report: &Report,
        now: UnixMillis,
    ) -> Result<ManagementLease> {
        let tx = self.connection.write()?;
        let parent = instances::find(&tx, request.instance)?;
        if parent.attempt != request.expected_attempt {
            return Err(StoreError::conflict(
                "management application attempt changed",
            ));
        }

        let node = parent.worker;
        if parent.desired != DesiredState::Stopped
            || !parent.observed.ended()
            || !dispatch::terminated(&tx, &parent)?
        {
            return Err(StoreError::conflict(
                "management requires confirmed application termination",
            ));
        }

        let existing = leases(&tx, None)?;
        if let Some(lease) = existing_lease(&existing, &parent, node, request, now)? {
            return Ok(lease);
        }

        let intent = Intent {
            id: AttemptId::new(),
            instance: parent.id,
            source_attempt: parent.attempt,
            request_id: request.request_id,
            action_digest: protocol::action_digest(&request.action)?,
            created_at: now,
            expires_at: now + copy::TRANSFER_TIMEOUT,
            desired: Desired::Open,
        };
        intent.validate()?;
        admit(&tx, node, report)?;
        if matches!(request.action, copy::Action::Upload { .. }) {
            bind_copy_in(&tx, request.request_id, parent.id, &request.action)?;
        }

        let lease = ManagementLease {
            node,
            intent,
            action: request.action.clone(),
            state: State::Reserved,
            command: None,
        };
        put_lease(&tx, &lease)?;
        tx.commit()?;
        Ok(lease)
    }

    pub fn close_management(&mut self, id: AttemptId) -> Result<()> {
        let tx = self.connection.write()?;
        let mut lease = find(&tx, id)?;
        lease.intent.desired = Desired::Closed;
        put_lease(&tx, &lease)?;
        tx.commit()
    }

    pub fn expire_management(&mut self, now: UnixMillis) -> Result<()> {
        if !records::exists(&self.connection, LEASE_EXPIRED, [now])? {
            return Ok(());
        }

        let tx = self.connection.write()?;
        for mut lease in leases(&tx, None)? {
            if lease.intent.desired == Desired::Open && now >= lease.intent.expires_at {
                lease.intent.desired = Desired::Closed;
                put_lease(&tx, &lease)?;
            }
        }

        tx.commit()
    }

    pub fn management_accepted(&self, id: AttemptId) -> Result<bool> {
        let tx = self.connection.snapshot()?;
        let lease = find(&tx, id)?;
        let accepted =
            records::value::<Option<u64>>(&tx, ACCEPTED_SEQUENCE, [lease.node])?.flatten();
        Ok(lease
            .command
            .is_some_and(|issued| accepted.is_some_and(|accepted| accepted >= issued.get())))
    }

    pub fn cached_management_upload(
        &self,
        instance: InstanceId,
        request: RequestId,
        action: &copy::Action,
    ) -> Result<Option<copy::Receipt>> {
        if !matches!(action, copy::Action::Upload { .. }) {
            return Ok(None);
        }

        let leases: Vec<ManagementLease> = records::list(
            &self.connection,
            LIST_REQUEST_LEASES,
            params![instance, request],
        )?;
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
}

// Returns the open lease this request already holds; refuses a conflicting or
// concurrent operation on the instance, or a worker at capacity.
fn existing_lease(
    existing: &[ManagementLease],
    parent: &Instance,
    node: NodeId,
    request: &protocol::Request,
    now: UnixMillis,
) -> Result<Option<ManagementLease>> {
    for lease in existing {
        if lease.intent.instance == parent.id
            && lease.intent.request_id == request.request_id
            && lease.action != request.action
        {
            return Err(StoreError::conflict(
                "copy request ID was already bound to different contents or destination",
            ));
        }
        if lease.intent.instance == parent.id && !lease.state.terminated() {
            return if lease.intent.request_id == request.request_id
                && lease.action == request.action
                && lease.intent.desired == Desired::Open
                && now < lease.intent.expires_at
            {
                Ok(Some(lease.clone()))
            } else {
                Err(StoreError::busy(
                    "instance has an active management operation",
                ))
            };
        }
    }

    if existing.iter().filter(|lease| lease.node == node).count() >= protocol::MAX_JOBS {
        return Err(StoreError::busy("worker management capacity is full"));
    }
    Ok(None)
}

#[cfg(test)]
mod tests;
