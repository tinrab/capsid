use std::{fmt::Display, str::FromStr};

use capsid_database::{
    Resource, Result, StoreError,
    records::{exists, get, list},
    target::Target,
};
use capsid_model::{Name, ProjectId};
use rusqlite::{Connection, ToSql, params};
use serde::de::DeserializeOwned;

use crate::scope::Scope;

// A record the controller finds by ID or by name within a project.
pub(crate) trait Named: DeserializeOwned {
    type Id: FromStr + ToSql + Display;

    const RESOURCE: Resource;

    const BY_ID: &'static str;

    const BY_NAME: &'static str;

    const NAME_TAKEN: &'static str;
}

// Implements `Named` for the records of a table with the columns `id`,
// `project`, `name`, and `record`. A removed record gives its name up, so
// `held` limits a lookup by ID to records that still have theirs.
macro_rules! named {
    ($record:ty { id: $id:ty, resource: $resource:ident, table: $table:literal $(,)? }) => {
        $crate::named::named!(@impl $record, $id, $resource, $table, "id = ?1");
    };
    ($record:ty { id: $id:ty, resource: $resource:ident, table: $table:literal, held $(,)? }) => {
        $crate::named::named!(
            @impl $record, $id, $resource, $table, "id = ?1 AND name IS NOT NULL"
        );
    };
    (@impl $record:ty, $id:ty, $resource:ident, $table:literal, $by_id:literal) => {
        impl $crate::named::Named for $record {
            type Id = $id;

            const RESOURCE: capsid_database::Resource = capsid_database::Resource::$resource;

            const BY_ID: &'static str = concat!(
                "SELECT record FROM ",
                $table,
                " WHERE ",
                $by_id,
                " AND (",
                $crate::scope::in_scope!("?2"),
                ")"
            );

            const BY_NAME: &'static str = concat!(
                "SELECT record FROM ",
                $table,
                " WHERE name = ?1 AND (",
                $crate::scope::in_scope!("?2"),
                ")"
            );

            const NAME_TAKEN: &'static str = concat!(
                "SELECT EXISTS(SELECT 1 FROM ",
                $table,
                " WHERE project IS ?1 AND name = ?2)"
            );
        }
    };
}

pub(crate) use named;

pub(crate) fn get_named<T: Named>(
    connection: &Connection,
    scope: Scope,
    target: &Target<T::Id>,
) -> Result<Option<T>> {
    match target {
        Target::Id(id) => get(connection, T::BY_ID, params![id, scope.glob()]),
        Target::Name(name) => {
            let mut found: Vec<T> = list(connection, T::BY_NAME, params![name, scope.glob()])?;
            if found.len() > 1 {
                return Err(StoreError::conflict(format!(
                    "{name} exists in several projects; select a project"
                )));
            }
            Ok(found.pop())
        }
    }
}

// The project's own record of the name that a spec gives, which is never an ID.
pub(crate) fn get_in<T: Named>(
    connection: &Connection,
    project: ProjectId,
    name: &Name,
) -> Result<Option<T>> {
    get(
        connection,
        T::BY_NAME,
        params![name.as_str(), Scope::Project(project).glob()],
    )
}

pub(crate) fn find_named<T: Named>(
    connection: &Connection,
    scope: Scope,
    target: impl Into<Target<T::Id>>,
) -> Result<T> {
    let target = target.into();
    get_named(connection, scope, &target)?
        .ok_or_else(|| StoreError::missing(T::RESOURCE, target.to_string()))
}

// By ID in every project, for the controller's own loops.
pub(crate) fn get_id<T: Named>(connection: &Connection, id: &T::Id) -> Result<Option<T>> {
    get(connection, T::BY_ID, params![id, Option::<String>::None])
}

pub(crate) fn find_id<T: Named>(connection: &Connection, id: &T::Id) -> Result<T> {
    get_id(connection, id)?.ok_or_else(|| StoreError::missing(T::RESOURCE, id.to_string()))
}

// Refuses a name that another record of the project has. A record of the
// cluster has no project.
pub(crate) fn ensure_free<T: Named>(
    connection: &Connection,
    project: impl Into<Option<ProjectId>>,
    name: &str,
) -> Result<()> {
    let project: Option<ProjectId> = project.into();
    if exists(connection, T::NAME_TAKEN, params![project, name])? {
        return Err(StoreError::conflict(format!(
            "{} {name} exists already",
            T::RESOURCE
        )));
    }
    Ok(())
}
