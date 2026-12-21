mod owners;

use std::collections::BTreeSet;

use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    AttemptId, CustomObjectId, KindId, ProjectId, Validate,
    event::{Detail, Event, Kind as EventKind},
    kind::{
        ApplyObject, CustomObject, Kind, KindSpec, MAX_FINALIZERS, MAX_KINDS, MAX_OBJECTS,
        MAX_WORK_OBJECTS, PutFinalizer, PutStatus, RECONCILE_LEASE_MS, Reconciler, Work, WorkClaim,
        validate_kind_name,
    },
    script::Delivery,
    time::UnixMillis,
};
use jsonschema::{Validator, draft202012};
use rusqlite::{Connection, params};
use serde_json::Value;

use crate::{
    controller::{ControllerStore, events, projects},
    scope::{Scope, in_projects, in_scope},
};

const KIND_IN: &str = "SELECT record FROM kinds WHERE project = ?1 AND name = ?2";

const KIND_BY_ID: &str = "SELECT record FROM kinds WHERE id = ?1";

const KINDS_IN: &str = "SELECT record FROM kinds WHERE project = ?1 ORDER BY name";

const COUNT_KINDS: &str = "SELECT COUNT(*) FROM kinds WHERE project = ?1";

// A kind of the same name in the project or a project below it.
const NAMED_BELOW: &str = concat!(
    "SELECT EXISTS(SELECT 1 FROM kinds WHERE name = ?1 AND ",
    in_projects!("?2"),
    ")"
);

const PUT_KIND: &str = "
    INSERT INTO kinds (id, project, name, record) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const DELETE_KIND: &str = "DELETE FROM kinds WHERE id = ?1";

const KIND_OF_SCRIPT: &str =
    "SELECT name FROM kinds WHERE project = ?1 AND json_extract(record, '$.spec.script') = ?2";

const KINDS_OF_SCRIPT: &str = "
    SELECT name FROM kinds WHERE project = ?1 AND json_extract(record, '$.spec.script') = ?2
    ORDER BY name";

const LIVE_SCRIPT: &str = "
    SELECT EXISTS(SELECT 1 FROM scripts WHERE project = ?1 AND name = ?2 AND state <> 'removed')";

const LIVE_WORKLOAD: &str = "
    SELECT EXISTS(SELECT 1 FROM workloads WHERE project = ?1 AND name = ?2 AND state = 'active')";

const OBJECT_IN: &str = "
    SELECT record FROM custom_objects WHERE project = ?1 AND kind = ?2 AND (name = ?3 OR id = ?3)";

const OBJECT_BY_ID: &str = "SELECT record FROM custom_objects WHERE id = ?1";

const OBJECTS: &str = concat!(
    "
    SELECT record FROM custom_objects
    WHERE kind = ?1 AND (",
    in_scope!("?2"),
    ")
    ORDER BY name"
);

const OBJECTS_OF_KIND: &str = "SELECT record FROM custom_objects WHERE kind = ?1 ORDER BY id";

const COUNT_OF_KIND: &str = "SELECT COUNT(*) FROM custom_objects WHERE kind = ?1";

const COUNT_OBJECTS: &str = "SELECT COUNT(*) FROM custom_objects WHERE project = ?1 AND kind = ?2";

const OBJECTS_OF_PROJECT: &str = "SELECT record FROM custom_objects WHERE project = ?1";

const PUT_OBJECT: &str = "
    INSERT INTO custom_objects (id, project, kind, name, record) VALUES (?1, ?2, ?3, ?4, ?5)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const DELETE_OBJECT: &str = "DELETE FROM custom_objects WHERE id = ?1";

// The events of a kind's objects after a sequence, oldest first.
const OBJECT_EVENTS: &str = "
    SELECT sequence, record FROM events
    WHERE sequence > ?1 AND kind = 'object' AND object LIKE ?2
    ORDER BY sequence LIMIT ?3";

const TRIMMED_THROUGH: &str = "SELECT COALESCE(MAX(sequence), 0) FROM event_trims";

// How many events one answer to a reconciler reads.
const WORK_EVENTS: usize = 1_000;

impl events::Evented for CustomObject {
    const KIND: EventKind = EventKind::Object;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.access_id()
    }

    fn name(&self) -> Option<String> {
        Some(format!("{}/{}", self.kind_name, self.name))
    }

    fn state(&self) -> String {
        self.state().to_owned()
    }

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        let Some(before) = before else {
            return Vec::new();
        };

        let mut details = Vec::new();
        if before.generation != after.generation {
            details.push(Detail::Generation {
                generation: after.generation,
            });
        }

        if before.status != after.status {
            details.push(Detail::Status);
        }

        if before.finalizers != after.finalizers {
            details.push(Detail::Finalizers {
                finalizers: after.finalizers.clone(),
            });
        }
        details
    }
}

// Whether an event asks the reconciler to look again: anything but what the
// reconciler wrote itself.
fn wants_reconcile(event: &Event) -> bool {
    event.details.is_empty()
        || event
            .details
            .iter()
            .any(|detail| !matches!(detail, Detail::Status | Detail::Finalizers { .. }))
}

fn save_kind(connection: &Connection, kind: &Kind) -> Result<()> {
    records::execute(
        connection,
        PUT_KIND,
        params![kind.id, kind.project, kind.name, records::encode(kind)?],
    )?;
    Ok(())
}

fn save_object(connection: &Connection, object: &CustomObject) -> Result<()> {
    records::execute(
        connection,
        PUT_OBJECT,
        params![
            object.id,
            object.project,
            object.kind,
            object.name,
            records::encode(object)?
        ],
    )?;
    Ok(())
}

// Writes an object and its event, or deletes it once its removal has nothing
// left to wait for.
fn write_object(
    connection: &Connection,
    before: Option<&CustomObject>,
    after: &CustomObject,
    now: UnixMillis,
) -> Result<()> {
    if after.removing_since.is_some() && after.finalizers.is_empty() {
        records::execute(connection, DELETE_OBJECT, [after.id])?;
        return events::removed(connection, after, now);
    }

    save_object(connection, after)?;
    events::record(connection, before, after, now)
}

// The kind of this name that `project` may use: its own, or one of a project
// above it.
fn usable(connection: &Connection, project: ProjectId, name: &str) -> Result<Kind> {
    for on in projects::path_ids(connection, project)?.into_iter().rev() {
        if let Some(kind) = records::get(connection, KIND_IN, params![on, name])? {
            return Ok(kind);
        }
    }
    Err(StoreError::missing(Resource::Kind, name))
}

pub(crate) fn find_kind(connection: &Connection, id: KindId) -> Result<Kind> {
    records::get(connection, KIND_BY_ID, [id])?
        .ok_or_else(|| StoreError::missing(Resource::Kind, id.to_string()))
}

fn object_in(
    connection: &Connection,
    project: ProjectId,
    kind: KindId,
    name: &str,
) -> Result<Option<CustomObject>> {
    records::get(connection, OBJECT_IN, params![project, kind, name])
}

pub(crate) fn object_by_id(connection: &Connection, id: CustomObjectId) -> Result<CustomObject> {
    records::get(connection, OBJECT_BY_ID, [id])?
        .ok_or_else(|| StoreError::missing(Resource::CustomObject, id.to_string()))
}

// Checks a spec against the kind's schema, with the first reasons it fails.
fn check_spec(kind: &Kind, spec: &Value) -> Result<()> {
    let validator = compile(&kind.spec.schema)?;
    let reasons: Vec<String> = validator
        .iter_errors(spec)
        .take(3)
        .map(|error| match error.instance_path().to_string() {
            path if path.is_empty() => error.to_string(),
            path => format!("{path}: {error}"),
        })
        .collect();
    if reasons.is_empty() {
        return Ok(());
    }

    Err(StoreError::invalid(format!(
        "the spec doesn't match the schema of kind {}: {}",
        kind.name,
        reasons.join("; ")
    )))
}

fn compile(schema: &Value) -> Result<Validator> {
    draft202012::new(schema)
        .map_err(|error| StoreError::invalid(format!("a kind's schema doesn't compile: {error}")))
}

impl ControllerStore {
    pub fn put_kind(&mut self, name: &str, spec: KindSpec, now: UnixMillis) -> Result<Kind> {
        validate_kind_name(name)?;
        spec.validate()?;
        compile(&spec.schema)?;
        let project = self.project();
        let tx = self.connection.write()?;
        let (live, resource, reconciler) = match spec.reconciler()? {
            Reconciler::Script(name) => (LIVE_SCRIPT, Resource::Script, name),
            Reconciler::Workload(name) => (LIVE_WORKLOAD, Resource::Workload, name),
        };
        if !records::exists(&tx, live, params![project, reconciler])? {
            return Err(StoreError::missing(resource, reconciler));
        }

        let current: Option<Kind> = records::get(&tx, KIND_IN, params![project, name])?;
        if current.is_none() {
            records::ensure_capacity(&tx, COUNT_KINDS, [project], MAX_KINDS, || {
                StoreError::quota_exceeded(format!("a project declares at most {MAX_KINDS} kinds"))
            })?;
            let path = projects::path_ids(&tx, project)?;
            for above in path.iter().filter(|above| **above != project) {
                if records::get::<Kind>(&tx, KIND_IN, params![above, name])?.is_some() {
                    return Err(StoreError::conflict(format!(
                        "a project above declares kind {name} already"
                    )));
                }
            }

            if records::exists(
                &tx,
                NAMED_BELOW,
                params![name, Scope::Subtree(project).glob()],
            )? {
                return Err(StoreError::conflict(format!(
                    "a project below declares kind {name} already"
                )));
            }
        }

        let kind = Kind {
            id: current
                .as_ref()
                .map_or_else(KindId::new, |current| current.id),
            project,
            name: name.to_owned(),
            spec,
            delivery: current
                .as_ref()
                .and_then(|current| current.delivery.clone()),
            created_at: current.map_or(now, |current| current.created_at),
        };
        save_kind(&tx, &kind)?;
        tx.commit()?;
        Ok(kind)
    }

    // The kinds the project may use: its own and those of the projects above.
    pub fn list_kinds(&self) -> Result<Vec<Kind>> {
        let tx = self.connection.snapshot()?;
        let mut kinds = Vec::new();
        for on in projects::path_ids(&tx, self.project())? {
            kinds.extend(records::list::<Kind>(&tx, KINDS_IN, [on])?);
        }
        Ok(kinds)
    }

    pub fn find_kind(&self, name: &str) -> Result<Kind> {
        usable(&self.connection, self.project(), name)
    }

    pub fn remove_kind(&mut self, name: &str) -> Result<Kind> {
        let project = self.project();
        let tx = self.connection.write()?;
        let kind: Kind = records::get(&tx, KIND_IN, params![project, name])?
            .ok_or_else(|| StoreError::missing(Resource::Kind, name))?;
        if records::count(&tx, COUNT_OF_KIND, [kind.id])? > 0 {
            return Err(StoreError::conflict(format!(
                "kind {name} has objects; remove them first"
            )));
        }

        records::execute(&tx, DELETE_KIND, [kind.id])?;
        tx.commit()?;
        Ok(kind)
    }

    // Creates an object, or changes its spec.
    pub fn apply_custom_object(
        &mut self,
        kind: &str,
        name: &str,
        request: &ApplyObject,
        now: UnixMillis,
    ) -> Result<CustomObject> {
        capsid_model::NAME.validate(name)?;
        request.validate()?;
        let project = self.project();
        let tx = self.connection.write()?;
        let kind = usable(&tx, project, kind)?;
        check_spec(&kind, &request.spec)?;
        let current = object_in(&tx, project, kind.id, name)?;
        let object = if let Some(current) = &current {
            check_revision(current, request.if_revision)?;
            if current.removing_since.is_some() {
                return Err(StoreError::conflict(format!(
                    "{}/{} is being removed",
                    kind.name, current.name
                )));
            }

            if current.spec == request.spec {
                return Ok(current.clone());
            }

            CustomObject {
                spec: request.spec.clone(),
                generation: current.generation + 1,
                revision: current.revision + 1,
                updated_at: now,
                ..current.clone()
            }
        } else {
            if request.if_revision.is_some_and(|revision| revision != 0) {
                return Err(StoreError::conflict(format!(
                    "{}/{name} doesn't exist",
                    kind.name
                )));
            }

            records::ensure_capacity(
                &tx,
                COUNT_OBJECTS,
                params![project, kind.id],
                MAX_OBJECTS,
                || {
                    StoreError::quota_exceeded(format!(
                        "a project has at most {MAX_OBJECTS} objects of one kind"
                    ))
                },
            )?;
            CustomObject {
                id: CustomObjectId::new(),
                kind: kind.id,
                kind_name: kind.name.clone(),
                project,
                name: name.to_owned(),
                spec: request.spec.clone(),
                status: Value::Null,
                generation: 1,
                revision: 1,
                finalizers: BTreeSet::new(),
                removing_since: None,
                created_at: now,
                updated_at: now,
            }
        };
        write_object(&tx, current.as_ref(), &object, now)?;
        tx.commit()?;
        Ok(object)
    }

    pub fn find_custom_object(&self, kind: &str, name: &str) -> Result<CustomObject> {
        let project = self.project();
        let kind = usable(&self.connection, project, kind)?;
        object_in(&self.connection, project, kind.id, name)?.ok_or_else(|| {
            StoreError::missing(Resource::CustomObject, format!("{}/{name}", kind.name))
        })
    }

    // The objects of a kind in the projects in scope.
    pub fn list_custom_objects(&self, kind: &str) -> Result<Vec<CustomObject>> {
        let kind = usable(&self.connection, self.project(), kind)?;
        records::list(
            &self.connection,
            OBJECTS,
            params![kind.id, self.scope.glob()],
        )
    }

    // Starts removing an object, which goes once its finalizers are gone;
    // `force` drops them.
    pub fn remove_custom_object(
        &mut self,
        kind: &str,
        name: &str,
        force: bool,
        now: UnixMillis,
    ) -> Result<CustomObject> {
        let project = self.project();
        let tx = self.connection.write()?;
        let kind = usable(&tx, project, kind)?;
        let current = object_in(&tx, project, kind.id, name)?.ok_or_else(|| {
            StoreError::missing(Resource::CustomObject, format!("{}/{name}", kind.name))
        })?;
        let object = removing(&current, force, now);
        if object != current {
            write_object(&tx, Some(&current), &object, now)?;
        }

        tx.commit()?;
        Ok(object)
    }

    // The objects of a kind its reconciler should bring about: every one when
    // it asks for all or takes the kind over, and otherwise those that changed
    // since `after`.
    pub fn kind_work(
        &mut self,
        kind: KindId,
        attempt: AttemptId,
        claim: &WorkClaim,
        now: UnixMillis,
    ) -> Result<Work> {
        let tx = self.connection.write()?;
        let mut kind = find_kind(&tx, kind)?;
        let resync_every_ms = kind.spec.resync_every_ms();
        let delivery = match &mut kind.delivery {
            Some(delivery) => delivery,
            None => kind.delivery.insert(Delivery {
                after: events::last_sequence(&tx)?,
                holder: None,
                held_until: now,
            }),
        };
        let mine = delivery.holder == Some(attempt);
        if !mine && delivery.holder.is_some() && delivery.held_until > now {
            return Ok(Work {
                held: false,
                objects: Vec::new(),
                next: delivery.after,
                more: false,
                resync_every_ms,
            });
        }

        let before = delivery.clone();
        if mine && let Some(after) = claim.after {
            delivery.after = delivery.after.max(after);
        }

        // A reconciler waits for changes by asking again, so the lease is
        // renewed only once half of it is spent; a write on every ask would
        // itself be a change that wakes the wait.
        delivery.holder = Some(attempt);
        if !mine || delivery.held_until < now.after(RECONCILE_LEASE_MS / 2) {
            delivery.held_until = now.after(RECONCILE_LEASE_MS);
        }

        let renewed = *delivery != before;
        let trimmed: u64 = records::one_row(&tx, TRIMMED_THROUGH, [], |row| row.get(0))?;
        let all = claim.all || !mine || delivery.after < trimmed;
        let (objects, next, more) = if all {
            let objects: Vec<CustomObject> = records::list(&tx, OBJECTS_OF_KIND, [kind.id])?;
            (objects, events::last_sequence(&tx)?, false)
        } else {
            changed(&tx, kind.id, delivery.after)?
        };
        let work = Work {
            held: true,
            objects,
            next,
            more,
            resync_every_ms,
        };
        if renewed {
            save_kind(&tx, &kind)?;
            tx.commit()?;
        }
        Ok(work)
    }

    pub fn put_custom_object_status(
        &mut self,
        kind: KindId,
        object: CustomObjectId,
        request: &PutStatus,
        now: UnixMillis,
    ) -> Result<CustomObject> {
        request.validate()?;
        let tx = self.connection.write()?;
        let current = object_of(&tx, kind, object)?;
        check_revision(&current, request.if_revision)?;
        if current.status == request.status {
            return Ok(current);
        }

        let changed = CustomObject {
            status: request.status.clone(),
            revision: current.revision + 1,
            updated_at: now,
            ..current.clone()
        };
        write_object(&tx, Some(&current), &changed, now)?;
        tx.commit()?;
        Ok(changed)
    }

    // Holds or lets go of an object's removal under one name; an object being
    // removed goes once the last name is let go.
    pub fn put_custom_object_finalizer(
        &mut self,
        kind: KindId,
        object: CustomObjectId,
        request: &PutFinalizer,
        now: UnixMillis,
    ) -> Result<CustomObject> {
        request.validate()?;
        let tx = self.connection.write()?;
        let current = object_of(&tx, kind, object)?;
        let mut finalizers = current.finalizers.clone();
        if request.held {
            if current.removing_since.is_some() {
                return Err(StoreError::conflict(format!(
                    "{}/{} is being removed",
                    current.kind_name, current.name
                )));
            }

            finalizers.insert(request.name.clone());
            if finalizers.len() > MAX_FINALIZERS {
                return Err(StoreError::quota_exceeded(format!(
                    "an object has at most {MAX_FINALIZERS} finalizers"
                )));
            }
        } else {
            finalizers.remove(&request.name);
        }

        if finalizers == current.finalizers {
            return Ok(current);
        }

        let changed = CustomObject {
            finalizers,
            revision: current.revision + 1,
            updated_at: now,
            ..current.clone()
        };
        write_object(&tx, Some(&current), &changed, now)?;
        tx.commit()?;
        Ok(changed)
    }

    // The kind of the scope's project whose objects `reconciler` reconciles.
    pub fn reconciled_kind(&self, reconciler: Reconciler<'_>, name: &str) -> Result<Kind> {
        let kind: Kind = records::get(&self.connection, KIND_IN, params![self.project(), name])?
            .ok_or_else(|| StoreError::missing(Resource::Kind, name))?;
        if kind.spec.reconciler()? != reconciler {
            return Err(StoreError::denied(format!(
                "{reconciler} doesn't reconcile kind {name}"
            )));
        }
        Ok(kind)
    }

    pub fn find_kind_by_id(&self, kind: KindId) -> Result<Kind> {
        find_kind(&self.connection, kind)
    }

    pub(crate) fn remove_kind_by_id(&mut self, kind: KindId) -> Result<Kind> {
        let tx = self.connection.write()?;
        let kind = find_kind(&tx, kind)?;
        if records::count(&tx, COUNT_OF_KIND, [kind.id])? > 0 {
            return Err(StoreError::conflict(format!(
                "kind {} has objects; remove them first",
                kind.name
            )));
        }

        records::execute(&tx, DELETE_KIND, [kind.id])?;
        tx.commit()?;
        Ok(kind)
    }

    // Starts removing every object of a project that is purged; those whose
    // finalizers hold them are left for a later pass.
    pub(crate) fn remove_project_objects(
        &mut self,
        project: ProjectId,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let objects: Vec<CustomObject> = records::list(&tx, OBJECTS_OF_PROJECT, [project])?;
        let mut held = 0;
        for object in objects {
            let changed = removing(&object, false, now);
            if changed != object {
                write_object(&tx, Some(&object), &changed, now)?;
            }

            if !changed.finalizers.is_empty() {
                held += 1;
            }
        }

        tx.commit()?;
        if held > 0 {
            return Err(StoreError::conflict(format!(
                "{held} objects wait for their kinds' scripts to let them go"
            )));
        }
        Ok(())
    }
}

// The kind that names the script, which then can't be removed.
pub(crate) fn kind_of_script(
    connection: &Connection,
    project: ProjectId,
    script: &str,
) -> Result<Option<String>> {
    records::value(connection, KIND_OF_SCRIPT, params![project, script])
}

// The kinds of a project whose objects the script reconciles.
pub(crate) fn kinds_of_script(
    connection: &Connection,
    project: ProjectId,
    script: &str,
) -> Result<BTreeSet<String>> {
    records::rows(
        connection,
        KINDS_OF_SCRIPT,
        params![project, script],
        |row| row.get(0),
    )
    .map(|names| names.into_iter().collect())
}

fn object_of(
    connection: &Connection,
    kind: KindId,
    object: CustomObjectId,
) -> Result<CustomObject> {
    let object = object_by_id(connection, object)?;
    if object.kind != kind {
        return Err(StoreError::missing(
            Resource::CustomObject,
            object.id.to_string(),
        ));
    }
    Ok(object)
}

fn check_revision(object: &CustomObject, expected: Option<u64>) -> Result<()> {
    match expected {
        Some(revision) if revision != object.revision => Err(StoreError::conflict(format!(
            "{}/{} is at revision {}, not {revision}",
            object.kind_name, object.name, object.revision
        ))),
        _ => Ok(()),
    }
}

fn removing(object: &CustomObject, force: bool, now: UnixMillis) -> CustomObject {
    let mut changed = object.clone();
    if changed.removing_since.is_none() {
        changed.removing_since = Some(now);
    }

    if force {
        changed.finalizers.clear();
    }

    if changed != *object {
        changed.revision += 1;
        changed.updated_at = now;
    }
    changed
}

// The objects of a kind whose events after `after` ask for a look, with the
// sequence to ask after next and whether more events wait.
fn changed(
    connection: &Connection,
    kind: KindId,
    after: u64,
) -> Result<(Vec<CustomObject>, u64, bool)> {
    let rows = records::rows(
        connection,
        OBJECT_EVENTS,
        params![after, format!("{kind}/%"), WORK_EVENTS],
        |row| Ok((row.get::<_, u64>(0)?, row.get::<_, String>(1)?)),
    )?;
    let more = rows.len() >= WORK_EVENTS;
    let mut next = if more {
        after
    } else {
        events::last_sequence(connection)?.max(after)
    };
    let mut wanted = BTreeSet::new();
    for (sequence, record) in rows {
        let event: Event = records::decode(&record)?;
        if more {
            next = sequence;
        }

        if wants_reconcile(&event)
            && let Some((_, id)) = event.object.split_once('/')
            && let Ok(id) = id.parse::<CustomObjectId>()
        {
            wanted.insert(id);
        }

        if wanted.len() >= MAX_WORK_OBJECTS {
            next = sequence;
            return Ok((objects(connection, &wanted)?, next, true));
        }
    }
    Ok((objects(connection, &wanted)?, next, more))
}

fn objects(connection: &Connection, ids: &BTreeSet<CustomObjectId>) -> Result<Vec<CustomObject>> {
    let mut objects = Vec::new();
    for id in ids {
        if let Some(object) = records::get(connection, OBJECT_BY_ID, [id])? {
            objects.push(object);
        }
    }
    Ok(objects)
}

#[cfg(test)]
mod tests;
