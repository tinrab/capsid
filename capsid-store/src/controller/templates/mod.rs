use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    DesiredState, Instance, InstanceId, MIB, ObservedState, ProjectId, RequestId, RevisionId,
    TemplateId, WorkloadId,
    access::Principal,
    project::{DEFAULT_SHARE, Limit, Share, Usage},
    run::RunSource,
    template::{
        CreateRequest, Defaults, Inspection, MAX_REQUESTS, RevisionConsumer, STORAGE_BUDGET, State,
        Template, validate_source,
    },
    workload::AcquisitionState,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, checkpoints, durables,
        instances::{find_instance, get_intent},
        management, pools,
        projects::{self, quota, usage},
        workloads, workspaces,
    },
    named::{self, Named},
    receipts::{self, RequestKind},
    scope::Scope,
};

const CLUSTER_SHARED: &str = "
    SELECT record FROM templates
    WHERE state <> 'deleted' AND json_extract(record, '$.share') = 'cluster'
        AND (id = ?1 OR name = ?1)";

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
    WHERE state <> 'deleted'
        AND (?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1))";

const CONSUMERS: &str = "
    SELECT r.request FROM run_intents r
    LEFT JOIN instances i ON i.creation_request = r.request
    WHERE json_extract(r.record, '$.source.kind') = 'template'
        AND json_extract(r.record, '$.source.template') = ?1
        AND (json_extract(r.record, '$.state.kind') = 'pending'
            OR (i.id IS NOT NULL AND i.state <> 'removed'))
        AND (?2 IS NULL OR r.project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))
    ORDER BY r.request";

const REVISION_CONSUMERS: &str = "
    SELECT r.id, r.workload FROM workload_sources s
    JOIN workload_revisions r ON r.id = s.revision
    JOIN workloads w ON w.id = r.workload
    WHERE json_extract(s.record, '$.state.template') = ?1
        AND (?2 IS NULL OR w.project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))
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

const LAUNCH_REVISION: &str = "SELECT revision FROM workload_launches WHERE request = ?1";

impl Named for Template {
    type Id = TemplateId;

    const RESOURCE: Resource = Resource::Template;

    const BY_ID: &'static str = "
        SELECT record FROM templates
        WHERE id = ?1
            AND (?2 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))";

    const BY_NAME: &'static str = "
        SELECT record FROM templates
        WHERE name = ?1
            AND (?2 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))";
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

fn find_template(connection: &Connection, id: TemplateId) -> Result<Template> {
    named::find_id::<Template>(connection, &id)
}

fn update_template(connection: &Connection, record: &Template) -> Result<()> {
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

pub(crate) fn operation_busy(connection: &Connection, instance: InstanceId) -> Result<bool> {
    records::exists(connection, OPERATION_BUSY, [instance])
}

pub(crate) fn admit_source(connection: &Connection, source: &RunSource) -> Result<()> {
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

fn reserved(connection: &Connection, scope: Scope) -> Result<u64> {
    records::unsigned(connection.query_row(RESERVED_BYTES, [scope.glob()], |row| row.get(0))?)
}

// A top-level project other than `default` whose terms set no snapshot limit
// gets a share of the cluster's template storage for its whole subtree, so
// that no tree takes all of it.
fn check_share(connection: &Connection, project: ProjectId, reservation: u64) -> Result<()> {
    let terms = projects::terms(connection, project)?;
    let Some(top) = terms.levels.first().map(|level| level.project) else {
        return Ok(());
    };
    if top == ProjectId::DEFAULT || terms.limit(Limit::SnapshotMib).is_some() {
        return Ok(());
    }

    let share = STORAGE_BUDGET.div_ceil(DEFAULT_SHARE);
    let held = reserved(connection, Scope::Subtree(top))?;
    if held.saturating_add(reservation) > share {
        return Err(StoreError::quota_exceeded(format!(
            "templates in this project tree hold {} of their {} MiB share of the cluster's template storage; a snapshot_mib limit in the project's profile replaces the share",
            held.div_ceil(MIB),
            share / MIB
        )));
    }
    Ok(())
}

// A shared template's consumers in other projects are theirs to see; the
// controller's own work, which removes a template, sees them all.
fn consumers(
    connection: &Connection,
    scope: Scope,
    template: TemplateId,
) -> Result<Vec<RequestId>> {
    records::values(connection, CONSUMERS, params![template, scope.glob()])
}

fn revision_consumers(
    connection: &Connection,
    scope: Scope,
    template: TemplateId,
) -> Result<Vec<RevisionConsumer>> {
    connection
        .prepare(REVISION_CONSUMERS)?
        .query_map(params![template, scope.glob()], |row| {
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

fn validate_create_request(request: &CreateRequest) -> Result<()> {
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
pub(crate) fn worker_work(connection: &Connection, instance: InstanceId) -> Result<Vec<Template>> {
    records::list(connection, WORKER_CAPTURES, [instance])
}

fn check_source(connection: &Connection, instance: &Instance) -> Result<()> {
    validate_source(&instance.spec)?;
    if instance.desired != DesiredState::Stopped
        || !matches!(instance.observed, ObservedState::Stopped { .. })
        || instance.job_group.is_some()
        || instance.publisher.is_some()
        || !instance.startup_workspaces.is_empty()
        || workspaces::protects_instance(connection, instance.id)?
        || workloads::owner(connection, instance.id)?.is_some()
    {
        return Err(StoreError::conflict(
            "template source must be an explicitly stopped standalone sandbox",
        ));
    }

    if operation_busy(connection, instance.id)?
        || checkpoints::operation_busy(connection, instance.id)?
        || management::busy(connection, instance.id)?
    {
        return Err(StoreError::conflict(
            "template source is owned by another lifecycle or file-management operation",
        ));
    }
    Ok(())
}

// Each template the project holds keeps room in its request history for the
// request that removes it.
fn check_capacity(
    connection: &Connection,
    home: Option<ProjectId>,
    project: ProjectId,
    reservation: u64,
) -> Result<()> {
    quota::admit_record(connection, home, project, Limit::Templates)?;
    receipts::ensure_capacity(
        connection,
        RequestKind::Template,
        Scope::Project(project),
        usage::count(connection, Scope::Project(project), Limit::Templates)?,
        MAX_REQUESTS as u64,
    )?;
    if reservation == 0
        || reservation > STORAGE_BUDGET
        || reserved(connection, Scope::All)?.saturating_add(reservation) > STORAGE_BUDGET
    {
        return Err(StoreError::quota_exceeded(
            "template storage budget is full",
        ));
    }
    check_share(connection, project, reservation)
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
        share: Share::Private,
    }
}

impl ControllerStore {
    pub fn list_templates(&self) -> Result<Vec<Template>> {
        records::list(
            &self.connection,
            "SELECT record FROM templates
            WHERE ?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1)
            ORDER BY rowid",
            [self.scope.glob()],
        )
    }

    pub fn list_template_operations(&self) -> Result<Vec<Template>> {
        records::list(&self.connection, OPERATIONS, [])
    }

    // A template of the project, else the nearest one a project above shares
    // with its subtree, else one shared with every project.
    pub fn find_template(&self, target: impl Into<Target<TemplateId>>) -> Result<Template> {
        let target = target.into();
        let project = match named::find_named(&self.connection, self.scope, target.clone()) {
            Err(StoreError::NotFound { .. }) => match self.scope.project() {
                Some(project) => project,
                None => {
                    return Err(StoreError::not_found(
                        Resource::Template,
                        target.to_string(),
                    ));
                }
            },
            found => return found,
        };

        let lineage = self.lineage(project)?;
        for ancestor in lineage.ancestors() {
            let shared: Option<Template> =
                named::get_named(&self.connection, Scope::Project(ancestor), &target)?;
            if let Some(shared) = shared.filter(|shared| shared.share == Share::Subtree) {
                return Ok(shared);
            }
        }

        let shared: Vec<Template> =
            records::list(&self.connection, CLUSTER_SHARED, [target.to_string()])?;
        match <[Template; 1]>::try_from(shared) {
            Ok([template]) => Ok(template),
            Err(shared) if shared.is_empty() => Err(StoreError::not_found(
                Resource::Template,
                target.to_string(),
            )),
            Err(_) => Err(StoreError::conflict(format!(
                "several projects share a template named {target} with the cluster; use its ID"
            ))),
        }
    }

    // Shares a template of the project with the projects below it or with
    // every project, or makes it private again.
    pub fn share_template(
        &mut self,
        target: impl Into<Target<TemplateId>>,
        share: Share,
    ) -> Result<Template> {
        let target = target.into();
        let tx = self.connection.write()?;
        let mut record: Template = named::find_named(&tx, self.scope, &target)?;
        if record.share != share {
            record.share = share;
            update_template(&tx, &record)?;
        }

        tx.commit()?;
        Ok(record)
    }

    pub fn inspect_template(&self, target: impl Into<Target<TemplateId>>) -> Result<Inspection> {
        let record = self.find_template(target)?;
        let tx = self.connection.snapshot()?;
        let revision_consumers = revision_consumers(&tx, self.scope, record.id)?;
        let mut workload_consumers: Vec<_> = revision_consumers
            .iter()
            .map(|owner| owner.workload)
            .collect();
        workload_consumers.sort_unstable();
        workload_consumers.dedup();
        Ok(Inspection {
            pool_consumers: pools::template_consumers(&tx, self.scope, record.id)?,
            durable_consumers: durables::template_consumers(&tx, self.scope, record.id)?,
            consumers: consumers(&tx, self.scope, record.id)?,
            workload_consumers,
            revision_consumers,
            record,
            catalogue_reserved_bytes: reserved(&tx, Scope::All)?,
            storage_budget: STORAGE_BUDGET,
        })
    }

    pub fn template_busy(&self, instance: InstanceId) -> Result<bool> {
        operation_busy(&self.connection, instance)
    }

    pub fn replay_create_template(&self, request: &CreateRequest) -> Result<Option<Template>> {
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
    ) -> Result<Template> {
        let project = self.project();
        if let Some(record) = self.replay_create_template(request)? {
            return Ok(record);
        }

        validate_create_request(request)?;
        let tx = self.connection.write()?;
        if let Some(name) = &request.name
            && records::exists(&tx, NAME_IN_USE, params![name, project])?
        {
            return Err(StoreError::conflict("template name is already in use"));
        }

        let instance: Instance = named::find_named(&tx, self.scope, &request.instance)?;
        check_source(&tx, &instance)?;
        check_capacity(&tx, self.home, instance.project, reservation)?;
        quota::admit(
            &tx,
            self.home,
            instance.project,
            &Usage {
                snapshot_mib: reservation.div_ceil(MIB),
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
        target: impl Into<Target<TemplateId>>,
        request: RequestId,
    ) -> Result<Template> {
        let target = target.into();
        let tx = self.connection.write()?;
        let replayed = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Template,
            request,
            |old: Receipt| match old {
                Receipt::Remove { selector, template } if target.matches(&template, &selector) => {
                    Some(template)
                }
                _ => None,
            },
        )?;
        if let Some(template) = replayed {
            return find_template(&tx, template);
        }

        let mut record: Template = named::find_named(&tx, self.scope, &target)?;
        if record.deletion_request.is_some() {
            return Err(StoreError::conflict(
                "template deletion already accepted; retry its retained deletion request ID",
            ));
        }

        record.state = State::Deleting;
        record.deletion_request = Some(request);
        update_template(&tx, &record)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Template,
            request,
            &Receipt::Remove {
                selector: target.to_string(),
                template: record.id,
            },
        )?;
        tx.commit()?;
        Ok(record)
    }

    pub fn observe_template(&mut self, expected: &Template, next: &Template) -> Result<bool> {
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

        update_template(&tx, next)?;
        tx.commit()?;
        Ok(true)
    }

    pub fn get_template_launch_source(&self, instance: InstanceId) -> Result<Option<TemplateId>> {
        let instance = find_instance(&self.connection, instance)?;
        let request: RequestId = self.connection.query_row(
            "SELECT creation_request FROM instances WHERE id = ?1",
            [instance.id],
            |row| row.get(0),
        )?;
        if let Some(intent) = get_intent(&self.connection, request)? {
            return Ok(match intent.source {
                RunSource::Template { template, .. } => Some(template),
                _ => None,
            });
        }

        let Some(revision) =
            records::value::<RevisionId>(&self.connection, LAUNCH_REVISION, [request])?
        else {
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
