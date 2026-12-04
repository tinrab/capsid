use std::{collections::HashSet, num::NonZeroU64};

use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, NodeId, ObservedState, RequestId,
    management::{self as protocol, Desired, Intent, Observation, State},
    time::UnixMillis,
};
use capsid_placement::{
    node::{Capability, Report},
    reservation::Reservations,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::controller::{ControllerStore, Resource, StoreError, records};

const LEASES: &str = "
    SELECT record FROM remote_management
    WHERE state <> 'released' AND (?1 IS NULL OR instance = ?1)
    ORDER BY rowid";

const SAVE_LEASE: &str = "
    INSERT INTO remote_management (id, instance, request, state, record)
    VALUES (?1, ?2, json_extract(?3, '$.intent.request'), json_extract(?3, '$.state.kind'), ?3)
    ON CONFLICT(id) DO UPDATE SET
        request = excluded.request,
        state = excluded.state,
        record = excluded.record";

const NODE_INSTANCES: &str = "
    SELECT record FROM instances
    WHERE worker = ?1 AND state <> 'removed'";

const EXPIRED_LEASES: &str = "
    SELECT EXISTS(
        SELECT 1 FROM remote_management
        WHERE state <> 'released'
        AND json_extract(record, '$.intent.desired') = 'open'
        AND json_extract(record, '$.intent.expires_ms') <= ?1
    )";

const ACCEPTED_SEQUENCE: &str = "
    SELECT json_extract(record, '$.accepted.sequence') FROM execution_channels WHERE node = ?1";

const REQUEST_LEASES: &str = "
    SELECT record FROM remote_management
    WHERE instance = ?1 AND request = ?2
    ORDER BY rowid DESC";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManagementLease {
    pub node: NodeId,

    pub intent: Intent,

    pub action: capsid_protocol::copy::Action,

    pub state: State,

    pub command: Option<NonZeroU64>,
}

fn leases(
    connection: &Connection,
    instance: Option<InstanceId>,
) -> Result<Vec<ManagementLease>, StoreError> {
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

fn save(
    connection: &super::authority::Transaction<'_>,
    lease: &ManagementLease,
) -> Result<(), StoreError> {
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

pub(crate) fn observed_leases(
    connection: &Connection,
    node: NodeId,
    instance: InstanceId,
    command: NonZeroU64,
    incoming: &[Observation],
) -> Result<Vec<ManagementLease>, StoreError> {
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
            "SELECT record FROM remote_management WHERE id = ?1 AND instance = ?2",
            params![observation.id, instance],
        )?
        .ok_or_else(|| StoreError::conflict("management proof has no controller grant"))?;
        if lease.node != node || lease.command.is_none_or(|granted| command < granted) {
            return Err(StoreError::conflict(
                "management proof belongs to another node or precedes its grant",
            ));
        }

        observation.validate(&lease.intent)?;
        if !lease.state.advances(&observation.state) {
            return Err(StoreError::conflict(
                "management proof moves backwards or changes a retained result",
            ));
        }

        if let Some(receipt) = observation.state.receipt()
            && let capsid_protocol::copy::Action::Upload { identity, .. } = &lease.action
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
    connection: &super::authority::Transaction<'_>,
    planned: &[ManagementLease],
) -> Result<(), StoreError> {
    for lease in planned {
        save(connection, lease)?;
    }
    Ok(())
}

pub fn reservations(
    connection: &Connection,
    node: NodeId,
    report: &Report,
) -> Result<Reservations, StoreError> {
    let mut reserved = Reservations::default();
    for lease in leases(connection, None)?
        .into_iter()
        .filter(|lease| lease.node == node)
    {
        reserved.disk_bytes = reserved
            .disk_bytes
            .saturating_add(lease.intent.temporary_bytes);
        if !lease.state.terminated() {
            let parent = super::find_instance(connection, lease.intent.instance)?;
            reserved.memory_mib = reserved
                .memory_mib
                .saturating_add(memory_delta(&parent, report));
        }
    }
    Ok(reserved)
}

fn memory_delta(parent: &Instance, report: &Report) -> u64 {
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
    report: &Report,
    bytes: u64,
) -> Result<(), StoreError> {
    let node = parent
        .worker
        .ok_or_else(|| StoreError::conflict("management requires an assigned worker"))?;
    if report.id != node
        || !report.has(Capability::Management)
        || !report.has(Capability::Execution)
    {
        return Err(StoreError::conflict(
            "worker does not support durable management intent",
        ));
    }

    let Reservations {
        memory_mib: mut memory,
        disk_bytes: mut disk,
    } = reservations(connection, node, report)?;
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
        return Err(StoreError::busy(
            "worker has no unreserved management memory or scratch capacity",
        ));
    }
    Ok(())
}

impl ControllerStore {
    pub fn find_management_lease(&self, id: AttemptId) -> Result<ManagementLease, StoreError> {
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
        report: &Report,
    ) -> Result<ManagementLease, StoreError> {
        request.action.validate()?;
        let tx = self.connection.write()?;
        let parent = super::find_instance(&tx, request.instance)?;
        if parent.attempt != request.expected_attempt {
            return Err(StoreError::conflict(
                "management application attempt changed",
            ));
        }

        let node = parent
            .worker
            .ok_or_else(|| StoreError::conflict("management requires an assigned worker"))?;
        if parent.desired != DesiredState::Stopped
            || !matches!(
                parent.observed,
                ObservedState::Stopped { .. } | ObservedState::Failed { .. }
            )
            || !super::dispatch::terminated(&tx, &parent)?
        {
            return Err(StoreError::conflict(
                "management requires confirmed application termination",
            ));
        }

        let existing = leases(&tx, None)?;
        if let Some(lease) = existing_lease(&existing, &parent, node, request)? {
            return Ok(lease);
        }

        let intent = Intent {
            id: AttemptId::new(),
            instance: parent.id,
            source_attempt: parent.attempt,
            request: request.request,
            action_digest: protocol::action_digest(&request.action)?,
            created_ms: request.now.as_ms(),
            expires_ms: request
                .now
                .as_ms()
                .checked_add(capsid_protocol::copy::DEADLINE.as_millis() as u64)
                .ok_or_else(|| StoreError::conflict("management expiry overflow"))?,
            runtime_image: request.runtime_image.clone(),
            temporary_bytes: request.temporary_bytes,
            desired: Desired::Open,
        };
        intent.validate()?;
        admit(&tx, &parent, report, request.temporary_bytes)?;
        if matches!(request.action, capsid_protocol::copy::Action::Upload { .. }) {
            super::bind_copy_in(&tx, request.request, parent.id, &request.action)?;
        }

        let lease = ManagementLease {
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
        let mut lease: ManagementLease = records::get(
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

    pub fn expire_management(&mut self, now: UnixMillis) -> Result<(), StoreError> {
        let cutoff = i64::try_from(now.as_ms())
            .map_err(|_| StoreError::conflict("management clock overflow"))?;
        if !records::exists(&self.connection, EXPIRED_LEASES, [cutoff])? {
            return Ok(());
        }

        let tx = self.connection.write()?;
        for mut lease in leases(&tx, None)? {
            if lease.intent.desired == Desired::Open && now.reached(lease.intent.expires_ms) {
                lease.intent.desired = Desired::Closed;
                save(&tx, &lease)?;
            }
        }

        tx.commit()?;
        Ok(())
    }

    pub fn management_accepted(&self, id: AttemptId) -> Result<bool, StoreError> {
        let lease = self.find_management_lease(id)?;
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
        action: &capsid_protocol::copy::Action,
    ) -> Result<Option<capsid_protocol::copy::Receipt>, StoreError> {
        if !matches!(action, capsid_protocol::copy::Action::Upload { .. }) {
            return Ok(None);
        }

        let leases: Vec<ManagementLease> =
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

    pub fn list_management_images(
        &self,
    ) -> Result<Vec<capsid_protocol::ContentDigest>, StoreError> {
        Ok(leases(&self.connection, None)?
            .into_iter()
            .filter_map(|lease| lease.intent.runtime_image)
            .collect())
    }
}

// Returns the open lease this request already holds; refuses a conflicting or
// concurrent operation on the instance, or a worker at capacity.
fn existing_lease(
    existing: &[ManagementLease],
    parent: &Instance,
    node: NodeId,
    request: &protocol::Request,
) -> Result<Option<ManagementLease>, StoreError> {
    for lease in existing {
        if lease.intent.instance == parent.id
            && lease.intent.request == request.request
            && lease.action != request.action
        {
            return Err(StoreError::conflict(
                "copy request ID was already bound to different contents or destination",
            ));
        }
        if lease.intent.instance == parent.id && !lease.state.terminated() {
            return if lease.intent.request == request.request
                && lease.action == request.action
                && lease.intent.desired == Desired::Open
                && !request.now.reached(lease.intent.expires_ms)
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
