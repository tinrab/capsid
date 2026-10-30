//! Template acceptance, source fencing, immutable selection, and reference ownership.

use rusqlite::{Connection, OptionalExtension as _, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{ControllerStore, Resource, StoreError, find_instance, workloads};
use crate::{
    domain::{DesiredState, InstanceId, ObservedState, RequestId, RunSource},
    template::{
        CreateRequest, Defaults, Inspection, MAX_REQUESTS, MAX_TEMPLATES, Record, RevisionConsumer,
        STORAGE_BUDGET, State,
    },
    workload::AcquisitionState,
};

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Receipt {
    Create {
        selector: String,
        name: Option<String>,
        template: Uuid,
    },
    Remove {
        selector: String,
        template: Uuid,
    },
}

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch("CREATE TABLE IF NOT EXISTS templates(id TEXT PRIMARY KEY,name TEXT UNIQUE,instance TEXT NOT NULL REFERENCES instances(id),record TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS templates_source ON templates(instance);")?;
    Ok(())
}

fn conflict(message: &str) -> StoreError {
    StoreError::Conflict(message.into())
}

fn lookup(connection: &Connection, target: &str) -> Result<Record, StoreError> {
    let record: Option<String> = connection
        .query_row(
            "SELECT record FROM templates WHERE id=?1 OR name=?1",
            [target],
            |row| row.get(0),
        )
        .optional()?;
    serde_json::from_str(&record.ok_or_else(|| StoreError::not_found(Resource::Template, target))?)
        .map_err(StoreError::from)
}

fn receipt(connection: &Connection, request: RequestId) -> Result<Option<Receipt>, StoreError> {
    connection
        .query_row(
            "SELECT record FROM requests WHERE kind='template' AND request=?1",
            [request.to_string()],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|record| serde_json::from_str(&record).map_err(StoreError::from))
        .transpose()
}

fn save(connection: &Connection, record: &Record) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE templates SET name=?1,record=?2 WHERE id=?3",
        params![
            if record.state == State::Deleted {
                None
            } else {
                record.name.as_deref()
            },
            serde_json::to_string(record)?,
            record.id.to_string()
        ],
    )?;
    Ok(())
}

fn save_receipt(
    connection: &Connection,
    request: RequestId,
    record: &Receipt,
) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO requests(kind,request,record) VALUES('template',?1,?2)",
        params![request.to_string(), serde_json::to_string(record)?],
    )?;
    Ok(())
}

pub(super) fn operation_busy(
    connection: &Connection,
    instance: InstanceId,
) -> Result<bool, StoreError> {
    Ok(connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM templates WHERE instance=?1 AND
        (json_extract(record,'$.state.kind')='creating' OR
        (json_extract(record,'$.state.kind')='deleting' AND
        json_extract(record,'$.manifest') IS NULL)))",
        [instance.to_string()],
        |row| row.get(0),
    )?)
}

pub(super) fn admit_source(connection: &Connection, source: &RunSource) -> Result<(), StoreError> {
    if let RunSource::Template { template, spec, .. } = source {
        let record = lookup(connection, &template.to_string())?;
        if record.state != State::Ready || spec.image != record.image {
            return Err(conflict("template no longer admits new consumers"));
        }
    }
    Ok(())
}

fn reserved(connection: &Connection) -> Result<u64, StoreError> {
    Ok(connection
        .query_row(
            "SELECT CAST(COALESCE(SUM(json_extract(record,'$.reserved_bytes')),0) AS
        INTEGER) FROM templates WHERE json_extract(record,'$.state.kind') <>
        'deleted'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map(|value| value as u64)?)
}

fn consumers(connection: &Connection, template: Uuid) -> Result<Vec<RequestId>, StoreError> {
    connection
        .prepare(
            "SELECT r.request FROM run_intents r LEFT JOIN instances i ON
        i.creation_request=r.request WHERE
        json_extract(r.record,'$.source.kind')='template' AND
        json_extract(r.record,'$.source.template')=?1 AND
        (json_extract(r.record,'$.state.kind')='pending' OR (i.id IS NOT NULL
        AND json_extract(i.record,'$.observed.kind') <> 'removed')) ORDER BY
        r.request",
        )?
        .query_map([template.to_string()], |row| row.get::<_, String>(0))?
        .map(|row| {
            row?.parse()
                .map_err(|_| conflict("invalid retained template consumer identity"))
        })
        .collect()
}

fn revision_consumers(
    connection: &Connection,
    template: Uuid,
) -> Result<Vec<RevisionConsumer>, StoreError> {
    connection
        .prepare(
            "SELECT r.id,r.workload FROM workload_sources s JOIN workload_revisions r
        ON r.id=s.revision JOIN workloads w ON w.id=r.workload WHERE
        json_extract(s.record,'$.state.template')=?1 AND (w.name IS NOT NULL OR
        EXISTS(SELECT 1 FROM workload_launches l JOIN instances i ON
        i.creation_request=l.request WHERE l.revision=r.id AND
        json_extract(i.record,'$.observed.kind')<>'removed')) ORDER BY r.id",
        )?
        .query_map([template.to_string()], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .map(|row| {
            let (revision, workload) = row?;
            let instances = connection
                .prepare(
                    "SELECT i.id FROM workload_launches l JOIN instances i ON
                i.creation_request=l.request WHERE l.revision=?1 AND
                json_extract(i.record,'$.observed.kind')<>'removed' ORDER BY i.id",
                )?
                .query_map([&revision], |row| row.get::<_, String>(0))?
                .map(|row| {
                    row?.parse()
                        .map_err(|_| conflict("invalid retained template instance identity"))
                })
                .collect::<Result<_, _>>()?;
            Ok(RevisionConsumer {
                workload: workload
                    .parse()
                    .map_err(|_| conflict("invalid template workload identity"))?,
                revision: revision
                    .parse()
                    .map_err(|_| conflict("invalid template revision identity"))?,
                instances,
            })
        })
        .collect()
}

impl ControllerStore {
    /// List retained templates and deletion tombstones.
    pub fn templates(&self) -> Result<Vec<Record>, StoreError> {
        self.connection
            .prepare("SELECT record FROM templates ORDER BY rowid")?
            .query_map([], |row| row.get::<_, String>(0))?
            .map(|row| Ok(serde_json::from_str(&row?)?))
            .collect()
    }

    pub(crate) fn template_operations(&self) -> Result<Vec<Record>, StoreError> {
        self.connection
            .prepare(
                "SELECT record FROM templates WHERE json_extract(record,'$.state.kind')
            IN ('creating','deleting') ORDER BY rowid",
            )?
            .query_map([], |row| row.get::<_, String>(0))?
            .map(|row| Ok(serde_json::from_str(&row?)?))
            .collect()
    }

    /// Resolve one template by immutable identity or its current name.
    pub fn template(&self, target: &str) -> Result<Record, StoreError> {
        lookup(&self.connection, target)
    }

    /// Inspect storage reservations and the concrete references preventing collection.
    pub fn inspect_template(&self, target: &str) -> Result<Inspection, StoreError> {
        let record = self.template(target)?;
        let revision_consumers = revision_consumers(&self.connection, record.id)?;
        let mut workload_consumers: Vec<_> = revision_consumers
            .iter()
            .map(|owner| owner.workload)
            .collect();
        workload_consumers.sort_unstable();
        workload_consumers.dedup();
        Ok(Inspection {
            pool_consumers: super::pools::template_consumers(&self.connection, record.id)?,
            consumers: consumers(&self.connection, record.id)?,
            workload_consumers,
            revision_consumers,
            record,
            catalogue_reserved_bytes: reserved(&self.connection)?,
            storage_budget: STORAGE_BUDGET,
        })
    }

    /// A capture owns its source until completion or joined cleanup.
    pub fn template_busy(&self, instance: InstanceId) -> Result<bool, StoreError> {
        operation_busy(&self.connection, instance)
    }

    pub(crate) fn template_create_replay(
        &self,
        request: &CreateRequest,
    ) -> Result<Option<Record>, StoreError> {
        match receipt(&self.connection, request.request_id)? {
            None => Ok(None),
            Some(Receipt::Create {
                selector,
                name,
                template,
            }) if selector == request.instance && name == request.name => {
                self.template(&template.to_string()).map(Some)
            }
            _ => Err(conflict(
                "request ID belongs to another template mutation or capture input",
            )),
        }
    }

    /// Accept capture only after the runtime independently proves stopped disk ownership.
    pub(crate) fn create_template(
        &mut self,
        request: &CreateRequest,
        reservation: u64,
    ) -> Result<Record, StoreError> {
        if let Some(record) = self.template_create_replay(request)? {
            return Ok(record);
        }
        crate::domain::validate_instance_selector(&request.instance)
            .map_err(|error| conflict(&error.to_string()))?;
        if let Some(name) = &request.name {
            crate::domain::validate_instance_name(name)
                .map_err(|error| conflict(&error.to_string()))?;
            if name.parse::<Uuid>().is_ok() {
                return Err(conflict(
                    "template names cannot be UUIDs; use a descriptive name or omit it",
                ));
            }
        }
        if request.request_id.is_internal() {
            return Err(conflict(
                "template capture requires an operator request identity",
            ));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(name) = &request.name
            && tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM templates WHERE name=?1)",
                [name],
                |row| row.get::<_, bool>(0),
            )?
        {
            return Err(conflict("template name is already in use"));
        }
        let value: String = tx
            .query_row(
                "SELECT record FROM instances WHERE id=?1 OR name=?1",
                [&request.instance],
                |row| row.get(0),
            )
            .optional()?
            .ok_or_else(|| StoreError::not_found(Resource::Instance, request.instance.clone()))?;
        let instance: crate::domain::Instance = serde_json::from_str(&value)?;
        crate::template::validate_source(&instance.spec)
            .map_err(|error| conflict(&error.to_string()))?;
        if instance.worker.is_some()
            || instance.desired != DesiredState::Stopped
            || !matches!(instance.observed, ObservedState::Stopped { .. })
            || instance.job_group.is_some()
            || instance.publisher.is_some()
            || !instance.startup_workspaces.is_empty()
            || super::workspaces::protects_instance(&tx, instance.id)?
            || workloads::owner(&tx, instance.id)?.is_some()
        {
            return Err(conflict(
                "template source must be an explicitly stopped local standalone sandbox",
            ));
        }
        if operation_busy(&tx, instance.id)?
            || super::checkpoints::operation_busy(&tx, instance.id)?
            || super::management::busy(&tx, instance.id)?
        {
            return Err(conflict(
                "template source is owned by another lifecycle or file-management operation",
            ));
        }
        let count: i64 = tx.query_row(
            "SELECT COUNT(*) FROM templates WHERE json_extract(record,'$.state.kind') <> 'deleted'",
            [],
            |row| row.get(0),
        )?;
        let requests: i64 = tx.query_row(
            "SELECT COUNT(*) FROM requests WHERE kind='template'",
            [],
            |row| row.get(0),
        )?;
        if count >= MAX_TEMPLATES as i64 || requests >= (MAX_REQUESTS - MAX_TEMPLATES) as i64 {
            return Err(StoreError::Busy(
                "template catalogue or receipt capacity is full",
            ));
        }
        if reservation == 0
            || reservation > STORAGE_BUDGET
            || reserved(&tx)?.saturating_add(reservation) > STORAGE_BUDGET
        {
            return Err(StoreError::Busy("template storage budget is full"));
        }
        let mut process = instance.spec.process.clone();
        process.readiness = None;
        let record = Record {
            id: Uuid::new_v4(),
            name: request.name.clone(),
            request_id: request.request_id,
            instance: instance.id,
            source_attempt: instance.attempt,
            image: instance.spec.image,
            writable_mib: instance.spec.resources.writable_mib,
            defaults: Defaults {
                argv: instance.spec.argv,
                process,
            },
            reserved_bytes: reservation,
            state: State::Creating,
            manifest: None,
            blocked: None,
            deletion_request: None,
        };
        tx.execute(
            "INSERT INTO templates(id,name,instance,record) VALUES(?1,?2,?3,?4)",
            params![
                record.id.to_string(),
                record.name,
                record.instance.to_string(),
                serde_json::to_string(&record)?
            ],
        )?;
        save_receipt(
            &tx,
            request.request_id,
            &Receipt::Create {
                selector: request.instance.clone(),
                name: request.name.clone(),
                template: record.id,
            },
        )?;
        tx.commit()?;
        Ok(record)
    }

    /// Block new consumers atomically; existing accepted consumers retain ownership.
    pub fn remove_template(
        &mut self,
        target: &str,
        request: RequestId,
    ) -> Result<Record, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old) = receipt(&tx, request)? {
            return match old {
                Receipt::Remove { selector, template }
                    if target == selector || target == template.to_string() =>
                {
                    lookup(&tx, &template.to_string())
                }
                _ => Err(conflict(
                    "request ID belongs to another template mutation or target",
                )),
            };
        }
        let mut record = lookup(&tx, target)?;
        if record.deletion_request.is_some() {
            return Err(conflict(
                "template deletion already accepted; retry its retained deletion request ID",
            ));
        }
        record.state = State::Deleting;
        record.deletion_request = Some(request);
        save(&tx, &record)?;
        save_receipt(
            &tx,
            request,
            &Receipt::Remove {
                selector: target.into(),
                template: record.id,
            },
        )?;
        tx.commit()?;
        Ok(record)
    }

    pub(crate) fn observe_template(
        &mut self,
        expected: &Record,
        next: &Record,
    ) -> Result<bool, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if lookup(&tx, &expected.id.to_string())? != *expected {
            return Ok(false);
        }
        if next.id != expected.id
            || next.source_attempt != expected.source_attempt
            || next.image != expected.image
            || next.deletion_request != expected.deletion_request
        {
            return Err(conflict("template observation changed accepted ownership"));
        }
        save(&tx, next)?;
        tx.commit()?;
        Ok(true)
    }

    pub(crate) fn template_launch_source(
        &self,
        instance: InstanceId,
    ) -> Result<Option<Uuid>, StoreError> {
        let instance = find_instance(&self.connection, instance)?;
        let request: String = self.connection.query_row(
            "SELECT creation_request FROM instances WHERE id=?1",
            [instance.id.to_string()],
            |row| row.get(0),
        )?;
        let request = request
            .parse()
            .map_err(|_| conflict("invalid template instance creation identity"))?;
        if let Some(intent) = super::find_intent(&self.connection, request)? {
            return Ok(match intent.source {
                RunSource::Template { template, .. } => Some(template),
                _ => None,
            });
        }
        let revision: Option<String> = self
            .connection
            .query_row(
                "SELECT revision FROM workload_launches WHERE request=?1",
                [request.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        let Some(revision) = revision else {
            return Ok(None);
        };
        let source = self.revision_source(
            revision
                .parse()
                .map_err(|_| conflict("invalid template workload revision identity"))?,
        )?;
        Ok(match source.state {
            AcquisitionState::Ready { template, .. } => template,
            _ => None,
        })
    }
}

#[cfg(test)]
mod tests;
