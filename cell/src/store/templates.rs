//! Template acceptance, source fencing, immutable selection, and reference ownership.

use rusqlite::{Connection, OptionalExtension as _, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{ControllerStore, StoreError, find_instance, workloads};
use crate::{
    domain::{DesiredState, InstanceId, ObservedState, RequestId, RunSource},
    template::{
        CreateRequest, Defaults, Inspection, MAX_REQUESTS, MAX_TEMPLATES, Record, RevisionConsumer,
        STORAGE_BUDGET, State,
    },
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
        CREATE INDEX IF NOT EXISTS templates_source ON templates(instance);
        CREATE TABLE IF NOT EXISTS template_requests(request TEXT PRIMARY KEY,record TEXT NOT NULL);")?;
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
    serde_json::from_str(&record.ok_or_else(|| StoreError::TemplateNotFound(target.into()))?)
        .map_err(StoreError::from)
}

fn receipt(connection: &Connection, request: RequestId) -> Result<Option<Receipt>, StoreError> {
    connection
        .query_row(
            "SELECT record FROM template_requests WHERE request=?1",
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
        "INSERT INTO template_requests(request,record) VALUES(?1,?2)",
        params![request.to_string(), serde_json::to_string(record)?],
    )?;
    Ok(())
}

pub(super) fn operation_busy(
    connection: &Connection,
    instance: InstanceId,
) -> Result<bool, StoreError> {
    Ok(connection.query_row("SELECT EXISTS(SELECT 1 FROM templates WHERE instance=?1 AND (json_extract(record,'$.state.kind')='creating' OR (json_extract(record,'$.state.kind')='deleting' AND json_extract(record,'$.manifest') IS NULL)))", [instance.to_string()], |row| row.get(0))?)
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
    Ok(connection.query_row("SELECT CAST(COALESCE(SUM(json_extract(record,'$.reserved_bytes')),0) AS INTEGER) FROM templates WHERE json_extract(record,'$.state.kind') <> 'deleted'", [], |row| row.get::<_, i64>(0)).map(|value| value as u64)?)
}

fn consumers(connection: &Connection, template: Uuid) -> Result<Vec<RequestId>, StoreError> {
    connection.prepare("SELECT r.request FROM run_intents r LEFT JOIN instances i ON i.creation_request=r.request WHERE json_extract(r.record,'$.source.kind')='template' AND json_extract(r.record,'$.source.template')=?1 AND (json_extract(r.record,'$.state.kind')='pending' OR (i.id IS NOT NULL AND json_extract(i.record,'$.observed.kind') <> 'removed')) ORDER BY r.request")?
        .query_map([template.to_string()], |row| row.get::<_,String>(0))?
        .map(|row| row?.parse().map_err(|_| conflict("invalid retained template consumer identity"))).collect()
}

fn revision_consumers(
    connection: &Connection,
    template: Uuid,
) -> Result<Vec<RevisionConsumer>, StoreError> {
    connection.prepare("SELECT r.id,r.workload FROM workload_sources s JOIN workload_revisions r ON r.id=s.revision JOIN workloads w ON w.id=r.workload WHERE json_extract(s.record,'$.state.template')=?1 AND (w.name IS NOT NULL OR EXISTS(SELECT 1 FROM workload_launches l JOIN instances i ON i.creation_request=l.request WHERE l.revision=r.id AND json_extract(i.record,'$.observed.kind')<>'removed')) ORDER BY r.id")?
        .query_map([template.to_string()], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?
        .map(|row| {
            let (revision, workload) = row?;
            let instances = connection.prepare("SELECT i.id FROM workload_launches l JOIN instances i ON i.creation_request=l.request WHERE l.revision=?1 AND json_extract(i.record,'$.observed.kind')<>'removed' ORDER BY i.id")?
                .query_map([&revision], |row| row.get::<_, String>(0))?
                .map(|row| row?.parse().map_err(|_| conflict("invalid retained template instance identity")))
                .collect::<Result<_, _>>()?;
            Ok(RevisionConsumer {
                workload: workload.parse().map_err(|_| conflict("invalid template workload identity"))?,
                revision: revision.parse().map_err(|_| conflict("invalid template revision identity"))?,
                instances,
            })
        }).collect()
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
        self.connection.prepare("SELECT record FROM templates WHERE json_extract(record,'$.state.kind') IN ('creating','deleting') ORDER BY rowid")?.query_map([], |row| row.get::<_,String>(0))?.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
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
            .ok_or_else(|| StoreError::NotFound(request.instance.clone()))?;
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
        let requests: i64 = tx.query_row("SELECT COUNT(*) FROM template_requests", [], |row| {
            row.get(0)
        })?;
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
            crate::workload::AcquisitionState::Ready { template, .. } => template,
            _ => None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        domain::{Instance, InstanceSpec, OperationKind, RunSpec},
        template::Manifest,
    };

    type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

    fn stopped(store: &mut ControllerStore) -> Result<Instance> {
        let spec: InstanceSpec = serde_json::from_value(serde_json::json!({
            "name":"source","image":"a".repeat(64),"argv":["/bin/sh"],"env":{"TOKEN":"not-copied"},
            "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
        }))?;
        let instance = store.create(RequestId::new(), spec)?.instance;
        store.request(instance.id, RequestId::new(), OperationKind::Stop)?;
        store.observe(
            instance.id,
            instance.attempt,
            ObservedState::Stopped { outcome: None },
        )?;
        Ok(store.get("source")?)
    }

    fn capture(store: &mut ControllerStore) -> Result<(CreateRequest, Record)> {
        stopped(store)?;
        let request = CreateRequest {
            request_id: RequestId::new(),
            instance: "source".into(),
            name: Some("python".into()),
        };
        let record = store.create_template(&request, 128 * 1024 * 1024)?;
        Ok((request, record))
    }

    fn ready(store: &mut ControllerStore, record: &Record) -> Result<Record> {
        let artifact = crate::checkpoint::Artifact {
            size_bytes: 32 * 1024 * 1024,
            sha256: "b".repeat(64),
        };
        let mut next = record.clone();
        next.state = State::Ready;
        next.manifest = Some(Manifest {
            version: crate::template::VERSION,
            id: next.id,
            image: next.image.clone(),
            private_disk: artifact.clone(),
            kernel: artifact.clone(),
            runtime: artifact.clone(),
            application: artifact,
        });
        assert!(store.observe_template(record, &next)?);
        Ok(next)
    }

    #[test]
    fn test_capture_receipt_survives_restart_and_blocks_source_mutations() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let mut store = ControllerStore::open(&path)?;
        let (request, record) = capture(&mut store)?;
        assert!(
            store
                .request(record.instance, RequestId::new(), OperationKind::Start)
                .is_err()
        );
        assert!(
            store
                .request(record.instance, RequestId::new(), OperationKind::Remove)
                .is_err()
        );
        assert!(!serde_json::to_string(&record)?.contains("not-copied"));
        drop(store);
        let mut store = ControllerStore::open(&path)?;
        assert_eq!(store.create_template(&request, 1)?.id, record.id);
        let wrong = CreateRequest {
            name: Some("other".into()),
            ..request
        };
        assert!(store.create_template(&wrong, 1).is_err());
        let ready = ready(&mut store, &record)?;
        assert_eq!(store.template("python")?, ready);
        assert!(!store.template_busy(record.instance)?);
        Ok(())
    }

    #[test]
    fn test_deletion_preserves_accepted_consumer_and_rejects_new_consumers() -> Result {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let (_, record) = capture(&mut store)?;
        let record = ready(&mut store, &record)?;
        let mut run: RunSpec = serde_json::from_value(serde_json::json!({
            "name":"clone","image":"","template":"python","argv":[],"entrypoint":null,
            "working_directory":null,"user":null,"stop_signal":null,
            "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
        }))?;
        let mut spec = store.get("source")?.spec;
        spec.name = "clone".into();
        spec.env.clear();
        let source = RunSource::Template {
            template: record.id,
            manifest: cell_image::ContentDigest::read(b"manifest".as_slice())?,
            spec: Box::new(spec),
        };
        let request = RequestId::new();
        store.begin_run(request, run.clone(), source.clone())?;
        let remove = RequestId::new();
        store.remove_template("python", remove)?;
        assert_eq!(store.inspect_template("python")?.consumers, vec![request]);
        assert_eq!(
            store
                .begin_run(request, run.clone(), source.clone())?
                .request_id,
            request
        );
        run.name = "second".into();
        assert!(store.begin_run(RequestId::new(), run, source).is_err());
        store.cancel_run(request)?;
        assert!(store.inspect_template("python")?.consumers.is_empty());
        assert_eq!(store.remove_template("python", remove)?.id, record.id);
        Ok(())
    }

    #[test]
    fn test_deleted_name_reuse_cannot_redirect_capture_or_deletion_receipts() -> Result {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let (request, original) = capture(&mut store)?;
        let remove = RequestId::new();
        let deleting = store.remove_template("python", remove)?;
        let mut deleted = deleting.clone();
        deleted.state = State::Deleted;
        store.observe_template(&deleting, &deleted)?;
        let next_request = CreateRequest {
            request_id: RequestId::new(),
            ..request.clone()
        };
        let next = store.create_template(&next_request, 128 * 1024 * 1024)?;
        assert_ne!(next.id, original.id);
        assert_eq!(store.create_template(&request, 1)?.id, original.id);
        assert_eq!(store.remove_template("python", remove)?.id, original.id);
        assert_eq!(store.template("python")?.id, next.id);
        assert!(store.remove_template("python", request.request_id).is_err());
        Ok(())
    }

    #[test]
    fn test_template_storage_budget_keeps_failed_reservation_out_of_catalogue() -> Result {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        stopped(&mut store)?;
        let request = CreateRequest {
            request_id: RequestId::new(),
            instance: "source".into(),
            name: Some("full".into()),
        };
        assert!(matches!(
            store.create_template(&request, STORAGE_BUDGET + 1),
            Err(StoreError::Busy(_))
        ));
        assert!(store.templates()?.is_empty());
        let record = store.create_template(&request, STORAGE_BUDGET)?;
        ready(&mut store, &record)?;
        let next = CreateRequest {
            request_id: RequestId::new(),
            name: Some("extra".into()),
            ..request
        };
        assert!(matches!(
            store.create_template(&next, 1),
            Err(StoreError::Busy(_))
        ));
        assert_eq!(
            store.inspect_template("full")?.catalogue_reserved_bytes,
            STORAGE_BUDGET
        );
        assert_eq!(store.templates()?.len(), 1);
        Ok(())
    }

    #[test]
    fn test_created_and_stopped_clones_pin_template_until_instance_removal() -> Result {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let (_, record) = capture(&mut store)?;
        ready(&mut store, &record)?;
        let mut spec = store.get("source")?.spec;
        spec.name = "clone".into();
        let run: RunSpec = serde_json::from_value(serde_json::json!({
            "name":"clone", "template":"python", "image":"",
            "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
        }))?;
        let manifest = cell_image::ContentDigest::read(b"manifest".as_slice())?;
        let request = RequestId::new();
        store.begin_run(
            request,
            run.clone(),
            RunSource::Template {
                template: record.id,
                manifest: manifest.clone(),
                spec: Box::new(spec.clone()),
            },
        )?;
        let clone = store
            .create_run(
                request,
                crate::domain::NamedCreation { run, manifest },
                spec,
            )?
            .instance;
        store.request(clone.id, RequestId::new(), OperationKind::Stop)?;
        store.observe(
            clone.id,
            clone.attempt,
            ObservedState::Stopped { outcome: None },
        )?;
        store.remove_template("python", RequestId::new())?;
        assert_eq!(store.inspect_template("python")?.consumers, vec![request]);
        store.request(clone.id, RequestId::new(), OperationKind::Remove)?;
        assert_eq!(store.inspect_template("python")?.consumers, vec![request]);
        store.observe(clone.id, clone.attempt, ObservedState::Removed)?;
        assert!(store.inspect_template("python")?.consumers.is_empty());
        Ok(())
    }

    fn job_source(
        store: &ControllerStore,
        record: &Record,
        name: &str,
    ) -> Result<(crate::workload::Spec, RunSource)> {
        let definition = serde_json::from_value(serde_json::json!({
            "name":name,"kind":"job","template":"python","egress":"none",
            "command":["/bin/true"],"resources":{"cpu":1,"memory":"128MiB","writable":"32MiB"}
        }))?;
        let mut spec = store.get("source")?.spec;
        spec.name = name.into();
        spec.env.clear();
        spec.argv = vec!["/bin/true".into()];
        Ok((
            definition,
            RunSource::Template {
                template: record.id,
                manifest: cell_image::ContentDigest::read(b"pinned template manifest".as_slice())?,
                spec: Box::new(spec),
            },
        ))
    }

    #[test]
    fn test_service_revisions_pin_templates_through_scaling_rollback_and_removal() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let mut store = ControllerStore::open(&path)?;
        let (_, record) = capture(&mut store)?;
        let record = ready(&mut store, &record)?;
        let (mut definition, selection) = job_source(&store, &record, "workers")?;
        definition.template.kind = crate::workload::Kind::Service;
        let accepted = RequestId::new();
        let first =
            store.deploy_workload_with_source(accepted, definition.clone(), Some(selection))?;
        let pinned = store.revision_source(first.revision)?;
        store.remove_template("python", RequestId::new())?;
        drop(store);
        let mut store = ControllerStore::open(&path)?;
        assert_eq!(store.revision_source(first.revision)?, pinned);
        assert_eq!(store.deploy_workload(accepted, definition.clone())?, first);
        let (mut rejected, selection) = job_source(&store, &record, "new-service")?;
        rejected.template.kind = crate::workload::Kind::Service;
        assert!(matches!(
            store.deploy_workload_with_source(RequestId::new(), rejected, Some(selection)),
            Err(StoreError::Conflict(_))
        ));

        let second = store.create_template(
            &CreateRequest {
                request_id: RequestId::new(),
                instance: "source".into(),
                name: Some("python-v2".into()),
            },
            128 * 1024 * 1024,
        )?;
        let second = ready(&mut store, &second)?;
        let (_, selection) = job_source(&store, &second, "workers")?;
        definition.template.source = crate::workload::Source::Template("python-v2".into());
        let updated =
            store.deploy_workload_with_source(RequestId::new(), definition, Some(selection))?;
        assert_ne!(updated.revision, first.revision);
        let owners = store.inspect_template("python")?;
        assert_eq!(owners.workload_consumers, vec![first.id]);
        assert_eq!(owners.revision_consumers.len(), 1);
        assert_eq!(owners.revision_consumers[0].revision, first.revision);
        assert!(owners.revision_consumers[0].instances.is_empty());

        store.scale_workload("workers", RequestId::new(), 2)?;
        let rollback = RequestId::new();
        let restored = store.rollback_workload("workers", rollback, first.revision)?;
        assert_eq!(restored.desired_replicas, 2);
        assert_eq!(store.revision_source(restored.revision)?, pinned);
        assert_eq!(
            store.rollback_workload("workers", rollback, first.revision)?,
            restored
        );
        assert_eq!(
            store.inspect_template("python-v2")?.revision_consumers[0].revision,
            updated.revision
        );

        let deleting = store.remove_workload("workers", RequestId::new())?;
        for replica in deleting.replicas {
            store.observe_replica(
                deleting.id,
                replica.id,
                &replica.state,
                crate::workload::State::Removed,
            )?;
        }
        store.finish_workload_removal(first.id)?;
        assert!(
            store
                .inspect_template("python")?
                .revision_consumers
                .is_empty()
        );
        assert!(
            store
                .inspect_template("python-v2")?
                .revision_consumers
                .is_empty()
        );
        Ok(())
    }

    #[test]
    fn test_queued_template_jobs_pin_before_group_admission_and_survive_reopen() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let mut store = ControllerStore::open(&path)?;
        let (_, record) = capture(&mut store)?;
        let record = ready(&mut store, &record)?;
        let group = store.create_job_group(
            RequestId::new(),
            crate::job_group::Spec {
                name: "batch".into(),
                concurrency: 1.try_into()?,
            },
        )?;
        let request = RequestId::new();
        let (definition, source) = job_source(&store, &record, "first")?;
        let first = store.submit_group_job_with_source(
            &group.id.to_string(),
            request,
            definition.clone(),
            Some(source),
        )?;
        assert!(!store.group_launch_admitted(first.id)?);
        assert!(
            store
                .creation(first.job_replica().ok_or("missing replica")?.run_request)?
                .is_none()
        );
        assert_eq!(
            store.inspect_template("python")?.workload_consumers,
            vec![first.id]
        );
        let accepted = store.revision_source(first.revision)?;
        assert!(
            matches!(accepted.state,crate::workload::AcquisitionState::Ready { template:Some(id),.. } if id==record.id)
        );
        let deleting = store.remove_template("python", RequestId::new())?;
        drop(store);
        let mut store = ControllerStore::open(&path)?;
        assert_eq!(store.revision_source(first.revision)?, accepted);
        assert_eq!(
            store.inspect_template("python")?.workload_consumers,
            vec![first.id]
        );
        assert_eq!(
            store
                .submit_group_job_with_source(&group.id.to_string(), request, definition, None)?
                .id,
            first.id
        );
        let (definition, source) = job_source(&store, &record, "rejected")?;
        assert!(matches!(
            store.submit_group_job_with_source(
                &group.id.to_string(),
                RequestId::new(),
                definition,
                Some(source)
            ),
            Err(StoreError::Conflict(_))
        ));
        assert_eq!(store.workloads()?.len(), 1);
        assert_eq!(store.template(&record.id.to_string())?, deleting);
        Ok(())
    }

    #[test]
    fn test_template_jobs_and_services_wait_for_capacity_without_allocating_attempts() -> Result {
        for kind in [crate::workload::Kind::Job, crate::workload::Kind::Service] {
            capacity_wait(kind)?;
        }
        Ok(())
    }

    fn capacity_wait(kind: crate::workload::Kind) -> Result {
        let temporary = tempfile::tempdir()?;
        let root = temporary.path().join("node");
        let paths = crate::worker::DriverPaths {
            cell: "/unused/cell".into(),
            firecracker: "/unused/firecracker".into(),
            jailer: "/unused/jailer".into(),
        };
        let mut worker = crate::worker::Worker::open(
            root.clone(),
            crate::supervisor::RuntimeMode::DiagnosticUnjailed,
            paths,
        )?;
        let path = root.join("controller.db");
        crate::storage::ArtifactCache::configure(&root, None)?;
        let mut store = ControllerStore::open(&path)?;
        let (_, record) = capture(&mut store)?;
        let record = ready(&mut store, &record)?;
        let (mut definition, selection) = job_source(&store, &record, "waiting")?;
        definition.template.kind = kind;
        let job =
            store.deploy_workload_with_source(RequestId::new(), definition, Some(selection))?;
        let metadata = root.join("images").join(&record.image);
        std::fs::create_dir_all(&metadata)?;
        let artifact =
            serde_json::json!({"path":"unopened.ext4","sha256":"0".repeat(64),"size_bytes":1});
        std::fs::write(
            metadata.join("prepared.json"),
            serde_json::to_vec(&serde_json::json!({
                "schema_version":2,"architecture":"x86_64","firecracker_version":"1.17.0",
                "guest_protocol_version":cell_protocol::VERSION,"filesystem_template_version":cell_protocol::FILESYSTEM_TEMPLATE_VERSION,
                "kernel":artifact,"runtime":artifact,"application":artifact,"argv":["/bin/true"],"env":{},"process":cell_protocol::ProcessSettings::default()
            }))?,
        )?;
        worker.reserve_auxiliary(Some(crate::admission::Reservations {
            memory_mib: crate::admission::host_memory()?.0,
            disk_bytes: 0,
        }));
        let launch = job.replicas.first().ok_or("missing replica")?.run_request;
        for _ in 0..2 {
            let revision = store.workload_revision(job.revision)?;
            match crate::workload::sources::launch(
                &root,
                &mut worker,
                &mut store,
                &revision,
                launch,
                false,
            ) {
                Err(crate::runs::RunError::Io(error)) => {
                    assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock, "{error}")
                }
                Err(error) => return Err(error.into()),
                Ok(_) => return Err("capacity wait unexpectedly accepted a launch".into()),
            }
            drop(store);
            store = ControllerStore::open(&path)?;
        }
        assert!(store.creation(launch)?.is_none());
        if let Some(run) = job.job {
            assert_eq!(store.job_run(&job.id.to_string(), run)?.attempts, 0);
        }
        assert_eq!(std::fs::read_dir(root.join("attempts"))?.count(), 0);
        assert_eq!(
            store.inspect_template("python")?.workload_consumers,
            vec![job.id]
        );
        Ok(())
    }

    #[test]
    fn test_job_template_reference_survives_stopping_and_releases_after_removal() -> Result {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let (_, record) = capture(&mut store)?;
        let record = ready(&mut store, &record)?;
        let request = RequestId::new();
        let (definition, selection) = job_source(&store, &record, "task")?;
        let workload = store.deploy_workload_with_source(request, definition, Some(selection))?;
        let revision = store.workload_revision(workload.revision)?;
        let source = store.revision_source(revision.id)?;
        let crate::workload::AcquisitionState::Ready {
            manifest,
            mut resolved,
            ..
        } = source.state
        else {
            return Err("source is not ready".into());
        };
        let request = workload.job_replica().ok_or("missing replica")?.run_request;
        let mut run = revision.spec.run(revision.id);
        run.name = format!("wl-{request}");
        resolved.name = run.name.clone();
        store.remove_template("python", RequestId::new())?;
        let instance = store
            .create_run(
                request,
                crate::domain::NamedCreation { run, manifest },
                *resolved,
            )?
            .instance;
        assert_eq!(store.template_launch_source(instance.id)?, Some(record.id));
        store.request(instance.id, RequestId::new(), OperationKind::Stop)?;
        store.observe(
            instance.id,
            instance.attempt,
            ObservedState::Stopped { outcome: None },
        )?;
        assert_eq!(
            store.inspect_template("python")?.workload_consumers,
            vec![workload.id]
        );
        let deleting = store.remove_workload(&workload.id.to_string(), RequestId::new())?;
        let replica = deleting.job_replica().ok_or("missing replica")?;
        store.observe_replica(
            deleting.id,
            replica.id,
            &replica.state,
            crate::workload::State::Removed,
        )?;
        store.finish_workload_removal(deleting.id)?;
        // A declaration tombstone cannot hide a retained execution's disk ownership.
        assert_eq!(
            store.inspect_template("python")?.workload_consumers,
            vec![workload.id]
        );
        store.request(instance.id, RequestId::new(), OperationKind::Remove)?;
        store.observe(instance.id, instance.attempt, ObservedState::Removed)?;
        assert!(
            store
                .inspect_template("python")?
                .workload_consumers
                .is_empty()
        );
        Ok(())
    }

    #[test]
    fn test_capture_rejects_a_source_that_can_restart_or_has_external_state() -> Result {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let instance = stopped(&mut store)?;
        let baseline = serde_json::to_value(&instance.spec)?;
        for (key, value) in [
            ("auto_remove", serde_json::json!(true)),
            ("restart", serde_json::json!("unless-stopped")),
            (
                "secret_environment",
                serde_json::json!({"TOKEN":{"id":Uuid::new_v4(),"revision":1}}),
            ),
        ] {
            let mut input = baseline.clone();
            input[key] = value;
            let spec: InstanceSpec = serde_json::from_value(input)?;
            assert!(
                crate::template::validate_source(&spec).is_err(),
                "accepted source policy {key}"
            );
        }
        assert!(crate::template::validate_source(&instance.spec).is_ok());
        Ok(())
    }
}
