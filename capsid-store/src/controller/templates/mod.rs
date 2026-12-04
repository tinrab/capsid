use capsid_model::{
    DesiredState, Instance, InstanceId, ObservedState, ProjectId, RequestId, RevisionId,
    TemplateId, WorkloadId,
    access::Principal,
    project::Usage,
    run::RunSource,
    template::{
        CreateRequest, Defaults, Inspection, MAX_REQUESTS, MAX_TEMPLATES, RevisionConsumer,
        STORAGE_BUDGET, State, Template, validate_source,
    },
    workload::AcquisitionState,
};
use rusqlite::{Connection, OptionalExtension as _, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, Resource, StoreError, Target, find_instance,
        projects::quota,
        receipts::{self, RequestKind},
        records, workloads,
    },
    named::{self, Named},
};

const OPERATION_BUSY: &str = "
    SELECT EXISTS(
        SELECT 1 FROM templates
        WHERE instance = ?1
            AND (state = 'creating'
                OR (state = 'deleting' AND json_extract(record, '$.manifest') IS NULL))
    )";

const RESERVED_BYTES: &str = "
    SELECT CAST(COALESCE(SUM(json_extract(record, '$.reserved_bytes')), 0) AS INTEGER)
    FROM templates
    WHERE state <> 'deleted'";

const CONSUMERS: &str = "
    SELECT r.request FROM run_intents r
    LEFT JOIN instances i ON i.creation_request = r.request
    WHERE json_extract(r.record, '$.source.kind') = 'template'
        AND json_extract(r.record, '$.source.template') = ?1
        AND (json_extract(r.record, '$.state.kind') = 'pending'
            OR (i.id IS NOT NULL AND i.state <> 'removed'))
    ORDER BY r.request";

const REVISION_CONSUMERS: &str = "
    SELECT r.id, r.workload FROM workload_sources s
    JOIN workload_revisions r ON r.id = s.revision
    JOIN workloads w ON w.id = r.workload
    WHERE json_extract(s.record, '$.state.template') = ?1
        AND (w.name IS NOT NULL OR EXISTS(
            SELECT 1 FROM workload_launches l
            JOIN instances i ON i.creation_request = l.request
            WHERE l.revision = r.id AND i.state <> 'removed'
        ))
    ORDER BY r.id";

const REVISION_INSTANCES: &str = "
    SELECT i.id FROM workload_launches l
    JOIN instances i ON i.creation_request = l.request
    WHERE l.revision = ?1 AND i.state <> 'removed'
    ORDER BY i.id";

const OPERATIONS: &str = "
    SELECT record FROM templates
    WHERE state IN ('creating', 'deleting')
    ORDER BY rowid";

const WORKER_CAPTURES: &str = "
    SELECT record FROM templates
    WHERE instance = ?1 AND state = 'creating'
    ORDER BY rowid";

const NAME_IN_USE: &str = "SELECT EXISTS(SELECT 1 FROM templates WHERE name = ?1 AND project = ?2)";

const INSERT_TEMPLATE: &str = "INSERT INTO templates (id, name, instance, state, record, project)
    VALUES (?1, ?2, ?3, json_extract(?4, '$.state.kind'), ?4, json_extract(?4, '$.project'))";

const LIVE_TEMPLATES: &str = "SELECT COUNT(*) FROM templates WHERE state <> 'deleted'";

impl Named for Template {
    type Id = TemplateId;

    const RESOURCE: Resource = Resource::Template;

    const BY_ID: &'static str =
        "SELECT record FROM templates WHERE id = ?1 AND (?2 IS NULL OR project = ?2)";

    const BY_NAME: &'static str =
        "SELECT record FROM templates WHERE name = ?1 AND (?2 IS NULL OR project = ?2)";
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

fn find_template(connection: &Connection, id: TemplateId) -> Result<Template, StoreError> {
    named::find_id::<Template>(connection, &id)
}

fn save(connection: &Connection, record: &Template) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE templates SET name = ?1, record = ?2, state = json_extract(?2, '$.state.kind')
        WHERE id = ?3",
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
            return Err(StoreError::conflict(
                "template no longer admits new consumers",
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

fn validate_create_request(request: &CreateRequest) -> Result<(), StoreError> {
    capsid_model::SELECTOR.validate(&request.instance)?;
    if let Some(name) = &request.name {
        capsid_model::NAME.validate(name)?;
        if name.parse::<TemplateId>().is_ok() {
            return Err(StoreError::conflict(
                "template names cannot be UUIDs; use a descriptive name or omit it",
            ));
        }
    }

    if request.request_id.is_internal() {
        return Err(StoreError::conflict(
            "template capture requires an operator request identity",
        ));
    }
    Ok(())
}

// The captures a worker runs for a stopped instance it ran.
pub(crate) fn worker_work(
    connection: &Connection,
    instance: InstanceId,
) -> Result<Vec<Template>, StoreError> {
    records::list(connection, WORKER_CAPTURES, [instance])
}

fn check_source(connection: &Connection, instance: &Instance) -> Result<(), StoreError> {
    validate_source(&instance.spec)?;
    if instance.desired != DesiredState::Stopped
        || !matches!(instance.observed, ObservedState::Stopped { .. })
        || instance.job_group.is_some()
        || instance.publisher.is_some()
        || !instance.startup_workspaces.is_empty()
        || super::workspaces::protects_instance(connection, instance.id)?
        || workloads::owner(connection, instance.id)?.is_some()
    {
        return Err(StoreError::conflict(
            "template source must be an explicitly stopped standalone sandbox",
        ));
    }

    if operation_busy(connection, instance.id)?
        || super::checkpoints::operation_busy(connection, instance.id)?
        || super::management::busy(connection, instance.id)?
    {
        return Err(StoreError::conflict(
            "template source is owned by another lifecycle or file-management operation",
        ));
    }
    Ok(())
}

fn check_capacity(connection: &Connection, reservation: u64) -> Result<(), StoreError> {
    let count = records::count(connection, LIVE_TEMPLATES, [])?;
    let requests = receipts::count(connection, RequestKind::Template)?;
    if count >= MAX_TEMPLATES as u64 || requests >= (MAX_REQUESTS - MAX_TEMPLATES) as u64 {
        return Err(StoreError::busy(
            "template catalogue or receipt capacity is full",
        ));
    }

    if reservation == 0
        || reservation > STORAGE_BUDGET
        || reserved(connection)?.saturating_add(reservation) > STORAGE_BUDGET
    {
        return Err(StoreError::busy("template storage budget is full"));
    }
    Ok(())
}

fn new_template(
    request: &CreateRequest,
    instance: Instance,
    reservation: u64,
    created_by: Option<Principal>,
) -> Template {
    let mut process = instance.spec.process.clone();
    process.readiness = None;
    Template {
        created_by,
        id: TemplateId::new(),
        project: instance.project,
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
        shared: false,
    }
}

impl ControllerStore {
    pub fn list_templates(&self) -> Result<Vec<Template>, StoreError> {
        records::list(
            &self.connection,
            "SELECT record FROM templates WHERE ?1 IS NULL OR project = ?1 ORDER BY rowid",
            [self.scope],
        )
    }

    pub fn list_template_operations(&self) -> Result<Vec<Template>, StoreError> {
        records::list(&self.connection, OPERATIONS, [])
    }

    // A template of the project, or one `default` shares with every project.
    pub fn find_template(
        &self,
        target: impl Into<Target<TemplateId>>,
    ) -> Result<Template, StoreError> {
        let target = target.into();
        match named::find_named(&self.connection, self.scope, target.clone()) {
            Err(StoreError::NotFound { .. }) if self.scope.is_some() => {
                let shared: Template =
                    named::find_named(&self.connection, Some(ProjectId::DEFAULT), target)?;
                if shared.shared {
                    Ok(shared)
                } else {
                    Err(StoreError::not_found(
                        Resource::Template,
                        shared.id.to_string(),
                    ))
                }
            }
            found => found,
        }
    }

    // Shares a template of `default` with every project, or stops sharing it.
    pub fn share_template(&mut self, target: &str, shared: bool) -> Result<Template, StoreError> {
        let tx = self.connection.write()?;
        let mut record: Template = named::find_named(&tx, Some(ProjectId::DEFAULT), target)?;
        if record.shared != shared {
            record.shared = shared;
            save(&tx, &record)?;
        }

        tx.commit()?;
        Ok(record)
    }

    pub fn inspect_template(
        &self,
        target: impl Into<Target<TemplateId>>,
    ) -> Result<Inspection, StoreError> {
        let record = self.find_template(target)?;
        let tx = self.connection.snapshot()?;
        let revision_consumers = revision_consumers(&tx, record.id)?;
        let mut workload_consumers: Vec<_> = revision_consumers
            .iter()
            .map(|owner| owner.workload)
            .collect();
        workload_consumers.sort_unstable();
        workload_consumers.dedup();
        Ok(Inspection {
            pool_consumers: super::pools::template_consumers(&tx, record.id)?,
            consumers: consumers(&tx, record.id)?,
            workload_consumers,
            revision_consumers,
            record,
            catalogue_reserved_bytes: reserved(&tx)?,
            storage_budget: STORAGE_BUDGET,
        })
    }

    pub fn template_busy(&self, instance: InstanceId) -> Result<bool, StoreError> {
        operation_busy(&self.connection, instance)
    }

    pub fn replay_create_template(
        &self,
        request: &CreateRequest,
    ) -> Result<Option<Template>, StoreError> {
        receipts::replay(
            &self.connection,
            self.scope,
            RequestKind::Template,
            request.request_id,
            |old: Receipt| match old {
                Receipt::Create {
                    selector,
                    name,
                    template,
                } if selector == request.instance && name == request.name => Some(template),
                _ => None,
            },
        )?
        .map(|template| self.find_template(template))
        .transpose()
    }

    pub fn create_template(
        &mut self,
        request: &CreateRequest,
        reservation: u64,
    ) -> Result<Template, StoreError> {
        if let Some(record) = self.replay_create_template(request)? {
            return Ok(record);
        }

        validate_create_request(request)?;
        let tx = self.connection.write()?;
        if let Some(name) = &request.name
            && records::exists(
                &tx,
                NAME_IN_USE,
                params![name, self.scope.unwrap_or(ProjectId::DEFAULT)],
            )?
        {
            return Err(StoreError::conflict("template name is already in use"));
        }

        let instance: Instance = named::find_named(&tx, self.scope, &request.instance)?;
        check_source(&tx, &instance)?;
        check_capacity(&tx, reservation)?;
        quota::admit(
            &tx,
            instance.project,
            &Usage {
                snapshot_mib: reservation.div_ceil(quota::MIB),
                ..Usage::default()
            },
        )?;
        let record = new_template(request, instance, reservation, self.actor.clone());
        tx.execute(
            INSERT_TEMPLATE,
            params![
                record.id,
                record.name,
                record.instance,
                records::encode(&record)?
            ],
        )?;
        receipts::insert(
            &tx,
            self.scope,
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
    ) -> Result<Template, StoreError> {
        let tx = self.connection.write()?;
        let replayed = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Template,
            request,
            |old: Receipt| match old {
                Receipt::Remove { selector, template }
                    if target == selector || target == template.to_string() =>
                {
                    Some(template)
                }
                _ => None,
            },
        )?;
        if let Some(template) = replayed {
            return find_template(&tx, template);
        }

        let mut record: Template = named::find_named(&tx, self.scope, target)?;
        if record.deletion_request.is_some() {
            return Err(StoreError::conflict(
                "template deletion already accepted; retry its retained deletion request ID",
            ));
        }

        record.state = State::Deleting;
        record.deletion_request = Some(request);
        save(&tx, &record)?;
        receipts::insert(
            &tx,
            self.scope,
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

    pub fn observe_template(
        &mut self,
        expected: &Template,
        next: &Template,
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
            return Err(StoreError::conflict(
                "template observation changed accepted ownership",
            ));
        }

        save(&tx, next)?;
        tx.commit()?;
        Ok(true)
    }

    pub fn get_template_launch_source(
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
        let source = self.find_revision_source(revision)?;
        Ok(match source.state {
            AcquisitionState::Ready { template, .. } => template,
            _ => None,
        })
    }
}

#[cfg(test)]
mod tests;
