use capsid_core::Category;
use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    CustomObjectId, Name, ProjectId, RequestId, ScriptId,
    kind::{CustomObject, Kind, Owned, Reconciler},
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::{
    controller::{ControllerStore, kinds::find_object_id, projects},
    named,
};

const LIVE_SCRIPT_BY_ID: &str =
    "SELECT project, name FROM scripts WHERE id = ?1 AND state <> 'removed'";

const PUT_OWNED: &str = "
    INSERT INTO owned (resource, id, project, object) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(resource, id) DO UPDATE SET object = excluded.object";

const OWNER_BY_RECORD: &str = "SELECT object FROM owned WHERE resource = ?1 AND id = ?2";

const LIST_OWNED_BY_GONE: &str = "
    SELECT resource, id FROM owned
    WHERE object NOT IN (SELECT id FROM custom_objects)
    ORDER BY CASE resource WHEN 'workload' THEN 0 WHEN 'volume' THEN 1 ELSE 2 END, id";

const DELETE_OWNED: &str = "DELETE FROM owned WHERE resource = ?1 AND id = ?2";

impl ControllerStore {
    // The object that `script` may name as the owner of a record of the
    // scope's project: an object of a kind the script reconciles, declared in
    // that project or one above it, that isn't being removed. The object may
    // be in a project below the record's, as a tenant's object owns what the
    // platform's script runs for it in the platform's project.
    pub fn check_owner(&self, script: ScriptId, owner: CustomObjectId) -> Result<CustomObject> {
        let tx = self.connection.snapshot()?;
        check(&tx, script, owner, self.project())
    }

    pub fn own(&mut self, script: ScriptId, owner: CustomObjectId, owned: Owned) -> Result<()> {
        let project = self.project();
        let tx = self.connection.write()?;
        check(&tx, script, owner, project)?;
        let (resource, id) = key(owned);
        records::execute(&tx, PUT_OWNED, params![resource, id, project, owner])?;
        tx.commit()
    }

    pub fn get_owner(&self, owned: Owned) -> Result<Option<CustomObjectId>> {
        let (resource, id) = key(owned);
        records::value(&self.connection, OWNER_BY_RECORD, params![resource, id])
    }

    // Removes what objects that are gone owned: workloads first, then the
    // volumes they may have mounted, then buckets. A record that can't go yet
    // stays owned and is tried again on the next sweep.
    pub fn remove_owned_by_gone(&mut self, now: UnixMillis) -> Result<()> {
        let gone = records::rows(&self.connection, LIST_OWNED_BY_GONE, [], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        let mut first = None;
        for (resource, id) in gone {
            let owned = owned_of(&resource, &id)?;
            let removed = match owned {
                Owned::Workload(id) => self
                    .remove_workload(id, RequestId::new(), false, now)
                    .map(drop),
                Owned::Volume(id) => self.remove_volume(id, RequestId::new(), now).map(drop),
                Owned::Bucket(id) => self.remove_bucket(id).map(drop),
            };
            match removed {
                Err(error) if error.category() != Category::NotFound => {
                    first.get_or_insert(error);
                }
                _ => {
                    let (resource, id) = key(owned);
                    let tx = self.connection.write()?;
                    records::execute(&tx, DELETE_OWNED, params![resource, id])?;
                    tx.commit()?;
                }
            }
        }
        first.map_or(Ok(()), Err)
    }
}

fn check(
    connection: &Connection,
    script: ScriptId,
    owner: CustomObjectId,
    project: ProjectId,
) -> Result<CustomObject> {
    let (script_project, script_name): (ProjectId, Name) =
        records::row(connection, LIVE_SCRIPT_BY_ID, [script], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?
        .ok_or_else(|| StoreError::missing(Resource::Script, script.to_string()))?;
    let object = find_object_id(connection, owner)?;
    let kind: Kind = named::find_id(connection, &object.kind)?;
    if kind.project != script_project || kind.spec.reconciler()? != Reconciler::Script(&script_name)
    {
        return Err(StoreError::denied(format!(
            "script {script_name} doesn't reconcile kind {}",
            kind.name
        )));
    }

    if !projects::path_ids(connection, project)?.contains(&kind.project) {
        return Err(StoreError::denied(format!(
            "{}/{} owns records only in the project of kind {} and below",
            object.kind_name, object.name, kind.name
        )));
    }

    if object.removing_since.is_some() {
        return Err(StoreError::conflict(format!(
            "{}/{} is being removed",
            object.kind_name, object.name
        )));
    }
    Ok(object)
}

fn key(owned: Owned) -> (&'static str, String) {
    match owned {
        Owned::Workload(id) => ("workload", id.to_string()),
        Owned::Volume(id) => ("volume", id.to_string()),
        Owned::Bucket(id) => ("bucket", id.to_string()),
    }
}

fn owned_of(resource: &str, id: &str) -> Result<Owned> {
    let corrupt = || StoreError::corrupt(format!("owned {resource} {id} is not a record"));
    Ok(match resource {
        "workload" => Owned::Workload(id.parse().map_err(|error| corrupt().with_source(error))?),
        "volume" => Owned::Volume(id.parse().map_err(|error| corrupt().with_source(error))?),
        "bucket" => Owned::Bucket(id.parse().map_err(|error| corrupt().with_source(error))?),
        _ => return Err(corrupt()),
    })
}
