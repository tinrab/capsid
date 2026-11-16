use rusqlite::{Connection, OptionalExtension as _, params};
use serde::{Deserialize, Serialize};

use super::{
    ControllerStore, Resource, Selector, StoreError, find_instance,
    receipts::{self, RequestKind},
    records::{self, Named},
    workloads,
};
use crate::{
    domain::{
        DesiredState, Instance, InstanceId, ObservedState, RequestId, RevisionId, TemplateId,
        WorkloadId,
    },
    runs::RunSource,
    template::{
        CreateRequest, Defaults, Inspection, MAX_REQUESTS, MAX_TEMPLATES, Record, RevisionConsumer,
        STORAGE_BUDGET, State,
    },
    workload::AcquisitionState,
};

const OPERATION_BUSY: &str = "
    SELECT EXISTS(
        SELECT 1 FROM templates
        WHERE instance = ?1
            AND (json_extract(record, '$.state.kind') = 'creating'
                OR (json_extract(record, '$.state.kind') = 'deleting'
                    AND json_extract(record, '$.manifest') IS NULL))
    )";

const RESERVED_BYTES: &str = "
    SELECT CAST(COALESCE(SUM(json_extract(record, '$.reserved_bytes')), 0) AS INTEGER)
    FROM templates
    WHERE json_extract(record, '$.state.kind') <> 'deleted'";

const CONSUMERS: &str = "
    SELECT r.request FROM run_intents r
    LEFT JOIN instances i ON i.creation_request = r.request
    WHERE json_extract(r.record, '$.source.kind') = 'template'
        AND json_extract(r.record, '$.source.template') = ?1
        AND (json_extract(r.record, '$.state.kind') = 'pending'
            OR (i.id IS NOT NULL AND json_extract(i.record, '$.observed.kind') <> 'removed'))
    ORDER BY r.request";

const REVISION_CONSUMERS: &str = "
    SELECT r.id, r.workload FROM workload_sources s
    JOIN workload_revisions r ON r.id = s.revision
    JOIN workloads w ON w.id = r.workload
    WHERE json_extract(s.record, '$.state.template') = ?1
        AND (w.name IS NOT NULL OR EXISTS(
            SELECT 1 FROM workload_launches l
            JOIN instances i ON i.creation_request = l.request
            WHERE l.revision = r.id AND json_extract(i.record, '$.observed.kind') <> 'removed'
        ))
    ORDER BY r.id";

const REVISION_INSTANCES: &str = "
    SELECT i.id FROM workload_launches l
    JOIN instances i ON i.creation_request = l.request
    WHERE l.revision = ?1 AND json_extract(i.record, '$.observed.kind') <> 'removed'
    ORDER BY i.id";

const OPERATIONS: &str = "
    SELECT record FROM templates
    WHERE json_extract(record, '$.state.kind') IN ('creating', 'deleting')
    ORDER BY rowid";

const LIVE_TEMPLATES: &str =
    "SELECT COUNT(*) FROM templates WHERE json_extract(record, '$.state.kind') <> 'deleted'";

impl Named for Record {
    type Id = TemplateId;

    const RESOURCE: Resource = Resource::Template;

    const BY_ID: &'static str = "SELECT record FROM templates WHERE id = ?1";

    const BY_NAME: &'static str = "SELECT record FROM templates WHERE name = ?1";
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Receipt {
    Create {
        selector: String,
        name: Option<String>,
        template: TemplateId,
    },
    Remove {
        selector: String,
        template: TemplateId,
    },
}

pub(crate) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch("CREATE TABLE IF NOT EXISTS templates(id TEXT PRIMARY KEY,name TEXT UNIQUE,instance TEXT NOT NULL REFERENCES instances(id),record TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS templates_source ON templates(instance);")?;
    Ok(())
}

fn find_template(connection: &Connection, id: TemplateId) -> Result<Record, StoreError> {
    records::find(connection, Record::BY_ID, [id], Resource::Template, id)
}

fn save(connection: &Connection, record: &Record) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE templates SET name = ?1, record = ?2 WHERE id = ?3",
        params![
            if record.state == State::Deleted {
                None
            } else {
                record.name.as_deref()
            },
            records::encode(record)?,
            record.id
        ],
    )?;
    Ok(())
}

pub(crate) fn operation_busy(
    connection: &Connection,
    instance: InstanceId,
) -> Result<bool, StoreError> {
    records::exists(connection, OPERATION_BUSY, [instance])
}

pub(crate) fn admit_source(connection: &Connection, source: &RunSource) -> Result<(), StoreError> {
    if let RunSource::Template { template, spec, .. } = source {
        let record = find_template(connection, *template)?;
        if record.state != State::Ready || spec.image != record.image {
            return Err(StoreError::Conflict(
                "template no longer admits new consumers".into(),
            ));
        }
    }
    Ok(())
}

fn reserved(connection: &Connection) -> Result<u64, StoreError> {
    Ok(connection.query_row(RESERVED_BYTES, [], |row| row.get::<_, i64>(0))? as u64)
}

fn consumers(connection: &Connection, template: TemplateId) -> Result<Vec<RequestId>, StoreError> {
    records::values(connection, CONSUMERS, [template])
}

fn revision_consumers(
    connection: &Connection,
    template: TemplateId,
) -> Result<Vec<RevisionConsumer>, StoreError> {
    connection
        .prepare(REVISION_CONSUMERS)?
        .query_map([template], |row| {
            Ok((row.get::<_, RevisionId>(0)?, row.get::<_, WorkloadId>(1)?))
        })?
        .map(|row| {
            let (revision, workload) = row?;
            let instances = records::values(connection, REVISION_INSTANCES, [revision])?;
            Ok(RevisionConsumer {
                workload,
                revision,
                instances,
            })
        })
        .collect()
}

impl ControllerStore {
    pub fn templates(&self) -> Result<Vec<Record>, StoreError> {
        records::list(
            &self.connection,
            "SELECT record FROM templates ORDER BY rowid",
            [],
        )
    }

    pub(crate) fn template_operations(&self) -> Result<Vec<Record>, StoreError> {
        records::list(&self.connection, OPERATIONS, [])
    }

    pub fn template(&self, target: impl Selector) -> Result<Record, StoreError> {
        records::find_named(&self.connection, &target.selector())
    }

    pub fn inspect_template(&self, target: impl Selector) -> Result<Inspection, StoreError> {
        let target = &*target.selector();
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

    pub fn template_busy(&self, instance: InstanceId) -> Result<bool, StoreError> {
        operation_busy(&self.connection, instance)
    }

    pub(crate) fn created_template(
        &self,
        request: &CreateRequest,
    ) -> Result<Option<Record>, StoreError> {
        match receipts::get::<Receipt>(&self.connection, RequestKind::Template, request.request_id)?
        {
            None => Ok(None),
            Some(Receipt::Create {
                selector,
                name,
                template,
            }) if selector == request.instance && name == request.name => {
                self.template(template).map(Some)
            }
            _ => Err(StoreError::Conflict(
                "request ID belongs to another template mutation or capture input".into(),
            )),
        }
    }

    pub(crate) fn create_template(
        &mut self,
        request: &CreateRequest,
        reservation: u64,
    ) -> Result<Record, StoreError> {
        if let Some(record) = self.created_template(request)? {
            return Ok(record);
        }

        crate::domain::SELECTOR.validate(&request.instance)?;
        if let Some(name) = &request.name {
            crate::domain::NAME.validate(name)?;
            if name.parse::<TemplateId>().is_ok() {
                return Err(StoreError::Conflict(
                    "template names cannot be UUIDs; use a descriptive name or omit it".into(),
                ));
            }
        }

        if request.request_id.is_internal() {
            return Err(StoreError::Conflict(
                "template capture requires an operator request identity".into(),
            ));
        }

        let tx = self.connection.write()?;
        if let Some(name) = &request.name
            && records::exists(
                &tx,
                "SELECT EXISTS(SELECT 1 FROM templates WHERE name = ?1)",
                [name],
            )?
        {
            return Err(StoreError::Conflict(
                "template name is already in use".into(),
            ));
        }

        let instance: Instance = records::find_named(&tx, &request.instance)?;
        crate::template::validate_source(&instance.spec)?;
        if instance.worker.is_some()
            || instance.desired != DesiredState::Stopped
            || !matches!(instance.observed, ObservedState::Stopped { .. })
            || instance.job_group.is_some()
            || instance.publisher.is_some()
            || !instance.startup_workspaces.is_empty()
            || super::workspaces::protects_instance(&tx, instance.id)?
            || workloads::owner(&tx, instance.id)?.is_some()
        {
            return Err(StoreError::Conflict(
                "template source must be an explicitly stopped local standalone sandbox".into(),
            ));
        }

        if operation_busy(&tx, instance.id)?
            || super::checkpoints::operation_busy(&tx, instance.id)?
            || super::management::busy(&tx, instance.id)?
        {
            return Err(StoreError::Conflict(
                "template source is owned by another lifecycle or file-management operation".into(),
            ));
        }

        let count = records::count(&tx, LIVE_TEMPLATES, [])?;
        let requests = receipts::count(&tx, RequestKind::Template)?;
        if count >= MAX_TEMPLATES as u64 || requests >= (MAX_REQUESTS - MAX_TEMPLATES) as u64 {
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
            id: TemplateId::new(),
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
            "INSERT INTO templates (id, name, instance, record) VALUES (?1, ?2, ?3, ?4)",
            params![
                record.id,
                record.name,
                record.instance,
                records::encode(&record)?
            ],
        )?;
        receipts::insert(
            &tx,
            RequestKind::Template,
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

    pub fn remove_template(
        &mut self,
        target: &str,
        request: RequestId,
    ) -> Result<Record, StoreError> {
        let tx = self.connection.write()?;
        if let Some(old) = receipts::get::<Receipt>(&tx, RequestKind::Template, request)? {
            return match old {
                Receipt::Remove { selector, template }
                    if target == selector || target == template.to_string() =>
                {
                    find_template(&tx, template)
                }
                _ => Err(StoreError::Conflict(
                    "request ID belongs to another template mutation or target".into(),
                )),
            };
        }

        let mut record: Record = records::find_named(&tx, target)?;
        if record.deletion_request.is_some() {
            return Err(StoreError::Conflict(
                "template deletion already accepted; retry its retained deletion request ID".into(),
            ));
        }

        record.state = State::Deleting;
        record.deletion_request = Some(request);
        save(&tx, &record)?;
        receipts::insert(
            &tx,
            RequestKind::Template,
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
        let tx = self.connection.write()?;
        if find_template(&tx, expected.id)? != *expected {
            return Ok(false);
        }

        if next.id != expected.id
            || next.source_attempt != expected.source_attempt
            || next.image != expected.image
            || next.deletion_request != expected.deletion_request
        {
            return Err(StoreError::Conflict(
                "template observation changed accepted ownership".into(),
            ));
        }

        save(&tx, next)?;
        tx.commit()?;
        Ok(true)
    }

    pub(crate) fn template_launch_source(
        &self,
        instance: InstanceId,
    ) -> Result<Option<TemplateId>, StoreError> {
        let instance = find_instance(&self.connection, instance)?;
        let request: RequestId = self.connection.query_row(
            "SELECT creation_request FROM instances WHERE id = ?1",
            [instance.id],
            |row| row.get(0),
        )?;
        if let Some(intent) = super::find_intent(&self.connection, request)? {
            return Ok(match intent.source {
                RunSource::Template { template, .. } => Some(template),
                _ => None,
            });
        }

        let revision: Option<RevisionId> = self
            .connection
            .query_row(
                "SELECT revision FROM workload_launches WHERE request = ?1",
                [request],
                |row| row.get(0),
            )
            .optional()?;
        let Some(revision) = revision else {
            return Ok(None);
        };
        let source = self.revision_source(revision)?;
        Ok(match source.state {
            AcquisitionState::Ready { template, .. } => template,
            _ => None,
        })
    }
}

#[cfg(test)]
mod tests;
