mod owners;

use std::collections::BTreeSet;

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    AttemptId, CustomObjectId, KindId, Name, ProjectId, Valid,
    event::{Detail, Event, Kind as EventKind},
    kind::{
        ApplyObjectRequest, CustomObject, Kind, KindName, KindSpec, MAX_FINALIZERS, MAX_KINDS,
        MAX_OBJECTS, MAX_WORK_OBJECTS, PutFinalizerRequest, PutStatusRequest, RECONCILE_LEASE_MS,
        Reconciler, Work, WorkClaim,
    },
    script::Delivery,
    time::UnixMillis,
};
use jsonschema::{Validator, draft202012};
use rusqlite::{Connection, params};
use serde_json::Value;

use crate::{
    controller::{
        ControllerStore, events,
        projects::{self, quota},
    },
    named,
    scope::{Scope, in_projects, in_scope},
};

const LIST_KINDS: &str = "SELECT record FROM kinds WHERE project = ?1 ORDER BY name";

const COUNT_KINDS: &str = "SELECT COUNT(*) FROM kinds WHERE project = ?1";

// A kind of the same name in the project or a project below it.
const KIND_NAMED_BELOW: &str = concat!(
    "SELECT EXISTS(SELECT 1 FROM kinds WHERE name = ?1 AND ",
    in_projects!("?2"),
    ")"
);

const PUT_KIND: &str = "
    INSERT INTO kinds (id, project, name, record) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const DELETE_KIND: &str = "DELETE FROM kinds WHERE id = ?1";

const LIST_KINDS_OF_SCRIPT: &str = "
    SELECT name FROM kinds WHERE project = ?1 AND json_extract(record, '$.spec.script') = ?2
    ORDER BY name";

const LIVE_SCRIPT: &str = "
    SELECT EXISTS(SELECT 1 FROM scripts WHERE project = ?1 AND name = ?2 AND state <> 'removed')";

const LIVE_WORKLOAD: &str = "
    SELECT EXISTS(SELECT 1 FROM workloads WHERE project = ?1 AND name = ?2 AND state = 'active')";

const OBJECT_BY_NAME: &str = "
    SELECT record FROM custom_objects WHERE project = ?1 AND kind = ?2 AND (name = ?3 OR id = ?3)";

const OBJECT_BY_ID: &str = "SELECT record FROM custom_objects WHERE id = ?1";

const LIST_OBJECTS: &str = concat!(
    "
    SELECT record FROM custom_objects
    WHERE kind = ?1 AND (",
    in_scope!("?2"),
    ")
    ORDER BY name"
);

const LIST_OBJECTS_OF_KIND: &str = "SELECT record FROM custom_objects WHERE kind = ?1 ORDER BY id";

const COUNT_OBJECTS_OF_KIND: &str = "SELECT COUNT(*) FROM custom_objects WHERE kind = ?1";

const COUNT_OBJECTS: &str = "SELECT COUNT(*) FROM custom_objects WHERE project = ?1 AND kind = ?2";

const LIST_OBJECTS_OF_PROJECT: &str = "SELECT record FROM custom_objects WHERE project = ?1";

const PUT_OBJECT: &str = "
    INSERT INTO custom_objects (id, project, kind, name, record) VALUES (?1, ?2, ?3, ?4, ?5)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const DELETE_OBJECT: &str = "DELETE FROM custom_objects WHERE id = ?1";

// The events of a kind's objects after a sequence, oldest first.
const LIST_OBJECT_EVENTS: &str = "
    SELECT sequence, record FROM events
    WHERE sequence > ?1 AND kind = 'object' AND object LIKE ?2
    ORDER BY sequence LIMIT ?3";

const TRIMMED_THROUGH: &str = "SELECT COALESCE(MAX(sequence), 0) FROM event_trims";

// How many events one answer to a reconciler reads.
const WORK_EVENTS: usize = 1_000;

// What a removal does about the names that hold an object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Finalizers {
    // The object goes once its reconciler has let go of every name.
    Await,

    // For an object whose reconciler is gone.
    Drop,
}

named::named!(Kind {
    id: KindId,
    resource: Kind,
    table: "kinds"
});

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

fn put_kind(connection: &Connection, kind: &Kind) -> Result<()> {
    records::execute(
        connection,
        PUT_KIND,
        params![kind.id, kind.project, kind.name, records::encode(kind)?],
    )?;
    Ok(())
}

// Writes an object and its event, or deletes it once its removal has nothing
// left to wait for.
fn put_object(connection: &Connection, object: &CustomObject, now: UnixMillis) -> Result<()> {
    let before: Option<CustomObject> = records::get(connection, OBJECT_BY_ID, [object.id])?;
    if before.as_ref() == Some(object) {
        return Ok(());
    }

    if object.removing_since.is_some() && object.finalizers.is_empty() {
        records::execute(connection, DELETE_OBJECT, [object.id])?;
        return events::removed(connection, object, now);
    }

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
    events::record(connection, before.as_ref(), object, now)
}

// The kind that `project` may use: its own, or one of a project above it.
fn usable(
    connection: &Connection,
    project: ProjectId,
    target: impl Into<Target<KindId>>,
) -> Result<Kind> {
    let target = target.into();
    for on in projects::path_ids(connection, project)?.into_iter().rev() {
        if let Some(kind) = named::get_named(connection, Scope::Project(on), &target)? {
            return Ok(kind);
        }
    }
    Err(StoreError::missing(Resource::Kind, target.to_string()))
}

fn get_object(
    connection: &Connection,
    project: ProjectId,
    kind: KindId,
    name: &str,
) -> Result<Option<CustomObject>> {
    records::get(connection, OBJECT_BY_NAME, params![project, kind, name])
}

fn find_object(
    connection: &Connection,
    project: ProjectId,
    kind: &Kind,
    name: &str,
) -> Result<CustomObject> {
    get_object(connection, project, kind.id, name)?
        .ok_or_else(|| StoreError::missing(Resource::CustomObject, format!("{}/{name}", kind.name)))
}

fn find_object_id(connection: &Connection, id: CustomObjectId) -> Result<CustomObject> {
    records::find(connection, OBJECT_BY_ID, [id], Resource::CustomObject, id)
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
        .map_err(|error| StoreError::invalid("a kind's schema doesn't compile").with_source(error))
}

impl ControllerStore {
    pub fn put_kind(
        &mut self,
        name: &KindName,
        spec: Valid<KindSpec>,
        now: UnixMillis,
    ) -> Result<Kind> {
        let spec = spec.into_inner();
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

        let current = match usable(&tx, project, Target::Name(name.to_string())) {
            Ok(kind) if kind.project == project => Some(kind),
            Ok(_) => {
                return Err(StoreError::conflict(format!(
                    "a project above declares kind {name} already"
                )));
            }
            Err(error) if error.is_not_found() => None,
            Err(error) => return Err(error),
        };
        if current.is_none() {
            if records::exists(
                &tx,
                KIND_NAMED_BELOW,
                params![name, Scope::Subtree(project).glob()],
            )? {
                return Err(StoreError::conflict(format!(
                    "a project below declares kind {name} already"
                )));
            }

            quota::admit_counted(&tx, self.home, project, COUNT_KINDS, MAX_KINDS, "kinds")?;
        }

        let kind = Kind {
            id: current
                .as_ref()
                .map_or_else(KindId::new, |current| current.id),
            project,
            name: name.clone(),
            spec,
            delivery: current
                .as_ref()
                .and_then(|current| current.delivery.clone()),
            created_at: current.map_or(now, |current| current.created_at),
        };
        put_kind(&tx, &kind)?;
        tx.commit()?;
        Ok(kind)
    }

    // The kinds the project may use: its own and those of the projects above.
    pub fn list_kinds(&self) -> Result<Vec<Kind>> {
        let tx = self.connection.snapshot()?;
        let mut kinds = Vec::new();
        for on in projects::path_ids(&tx, self.project())? {
            kinds.extend(records::list::<Kind>(&tx, LIST_KINDS, [on])?);
        }
        Ok(kinds)
    }

    pub fn find_kind(&self, target: impl Into<Target<KindId>>) -> Result<Kind> {
        let tx = self.connection.snapshot()?;
        usable(&tx, self.project(), target)
    }

    pub fn remove_kind(&mut self, target: impl Into<Target<KindId>>) -> Result<Kind> {
        let tx = self.connection.write()?;
        let kind: Kind = named::find_named(&tx, self.scope, target)?;
        if records::count(&tx, COUNT_OBJECTS_OF_KIND, [kind.id])? > 0 {
            return Err(StoreError::conflict(format!(
                "kind {} has objects; remove them first",
                kind.name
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
        name: &Name,
        request: Valid<ApplyObjectRequest>,
        now: UnixMillis,
    ) -> Result<CustomObject> {
        let ApplyObjectRequest {
            request_id: _,
            spec,
            if_revision,
        } = request.into_inner();
        let project = self.project();
        let tx = self.connection.write()?;
        let kind = usable(&tx, project, kind)?;
        check_spec(&kind, &spec)?;
        let current = get_object(&tx, project, kind.id, name.as_str())?;
        let object = if let Some(current) = current {
            check_revision(&current, if_revision)?;
            if current.removing_since.is_some() {
                return Err(StoreError::conflict(format!(
                    "{}/{} is being removed",
                    kind.name, current.name
                )));
            }

            if current.spec == spec {
                return Ok(current);
            }

            CustomObject {
                spec,
                generation: current.generation + 1,
                revision: current.revision + 1,
                updated_at: now,
                ..current
            }
        } else {
            if if_revision.is_some_and(|revision| revision != 0) {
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
                name: name.clone(),
                spec,
                status: Value::Null,
                generation: 1,
                revision: 1,
                finalizers: BTreeSet::new(),
                removing_since: None,
                created_at: now,
                updated_at: now,
            }
        };
        put_object(&tx, &object, now)?;
        tx.commit()?;
        Ok(object)
    }

    pub fn find_custom_object(&self, kind: &str, name: &str) -> Result<CustomObject> {
        let project = self.project();
        let tx = self.connection.snapshot()?;
        let kind = usable(&tx, project, kind)?;
        find_object(&tx, project, &kind, name)
    }

    // The objects of a kind in the projects in scope.
    pub fn list_custom_objects(&self, kind: &str) -> Result<Vec<CustomObject>> {
        let tx = self.connection.snapshot()?;
        let kind = usable(&tx, self.project(), kind)?;
        records::list(&tx, LIST_OBJECTS, params![kind.id, self.scope.glob()])
    }

    // Starts removing an object, which goes once its finalizers are gone.
    pub fn remove_custom_object(
        &mut self,
        kind: &str,
        name: &str,
        finalizers: Finalizers,
        now: UnixMillis,
    ) -> Result<CustomObject> {
        let project = self.project();
        let tx = self.connection.write()?;
        let kind = usable(&tx, project, kind)?;
        let object = removing(find_object(&tx, project, &kind, name)?, finalizers, now);
        put_object(&tx, &object, now)?;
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
        let mut kind: Kind = named::find_id(&tx, &kind)?;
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
        let trimmed: u64 = records::one(&tx, TRIMMED_THROUGH, [])?;
        let all = claim.all || !mine || delivery.after < trimmed;
        let (objects, next, more) = if all {
            let objects: Vec<CustomObject> = records::list(&tx, LIST_OBJECTS_OF_KIND, [kind.id])?;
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
            put_kind(&tx, &kind)?;
            tx.commit()?;
        }
        Ok(work)
    }

    pub fn put_custom_object_status(
        &mut self,
        kind: KindId,
        object: CustomObjectId,
        request: Valid<PutStatusRequest>,
        now: UnixMillis,
    ) -> Result<CustomObject> {
        let tx = self.connection.write()?;
        let current = object_of(&tx, kind, object)?;
        check_revision(&current, request.if_revision)?;
        if current.status == request.status {
            return Ok(current);
        }

        let changed = CustomObject {
            status: request.into_inner().status,
            revision: current.revision + 1,
            updated_at: now,
            ..current
        };
        put_object(&tx, &changed, now)?;
        tx.commit()?;
        Ok(changed)
    }

    // Holds or lets go of an object's removal under one name; an object being
    // removed goes once the last name is let go.
    pub fn put_custom_object_finalizer(
        &mut self,
        kind: KindId,
        object: CustomObjectId,
        request: &PutFinalizerRequest,
        now: UnixMillis,
    ) -> Result<CustomObject> {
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
            ..current
        };
        put_object(&tx, &changed, now)?;
        tx.commit()?;
        Ok(changed)
    }

    // The kind of the scope's project whose objects `reconciler` reconciles.
    pub fn reconciled_kind(&self, reconciler: Reconciler<'_>, name: &str) -> Result<Kind> {
        let own = Scope::Project(self.project());
        let kind: Kind = named::find_named(&self.connection, own, name)?;
        if kind.spec.reconciler()? != reconciler {
            return Err(StoreError::denied(format!(
                "{reconciler} doesn't reconcile kind {name}"
            )));
        }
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
        let objects: Vec<CustomObject> = records::list(&tx, LIST_OBJECTS_OF_PROJECT, [project])?;
        let mut held = 0;
        for object in objects {
            let object = removing(object, Finalizers::Await, now);
            put_object(&tx, &object, now)?;
            if !object.finalizers.is_empty() {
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

// The kinds of a project whose objects the script reconciles.
pub(crate) fn kinds_of_script(
    connection: &Connection,
    project: ProjectId,
    script: &str,
) -> Result<BTreeSet<String>> {
    records::rows(
        connection,
        LIST_KINDS_OF_SCRIPT,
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
    let object = find_object_id(connection, object)?;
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

fn removing(object: CustomObject, finalizers: Finalizers, now: UnixMillis) -> CustomObject {
    let drops = finalizers == Finalizers::Drop && !object.finalizers.is_empty();
    if object.removing_since.is_some() && !drops {
        return object;
    }

    CustomObject {
        removing_since: object.removing_since.or(Some(now)),
        finalizers: if drops {
            BTreeSet::new()
        } else {
            object.finalizers
        },
        revision: object.revision + 1,
        updated_at: now,
        ..object
    }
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
        LIST_OBJECT_EVENTS,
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
