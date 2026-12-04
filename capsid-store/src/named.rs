use std::{fmt::Display, str::FromStr};

use capsid_database::{
    Resource, StoreError,
    records::{get, list},
    target::Target,
};
use capsid_model::ProjectId;
use rusqlite::{Connection, ToSql, params};
use serde::de::DeserializeOwned;

// A record the controller finds by ID or by name within a project.
pub(crate) trait Named: DeserializeOwned {
    type Id: FromStr + ToSql + Display;

    const RESOURCE: Resource;

    const BY_ID: &'static str;

    const BY_NAME: &'static str;
}

pub(crate) fn get_named<T: Named>(
    connection: &Connection,
    scope: Option<ProjectId>,
    target: &Target<T::Id>,
) -> Result<Option<T>, StoreError> {
    match target {
        Target::Id(id) => get(connection, T::BY_ID, params![id, scope]),
        Target::Name(name) => {
            let mut found: Vec<T> = list(connection, T::BY_NAME, params![name, scope])?;
            if found.len() > 1 {
                return Err(StoreError::conflict(format!(
                    "{name} exists in several projects; select a project"
                )));
            }
            Ok(found.pop())
        }
    }
}

pub(crate) fn find_named<T: Named>(
    connection: &Connection,
    scope: Option<ProjectId>,
    target: impl Into<Target<T::Id>>,
) -> Result<T, StoreError> {
    let target = target.into();
    get_named(connection, scope, &target)?
        .ok_or_else(|| StoreError::not_found(T::RESOURCE, target.to_string()))
}

// By ID in every project, for the controller's own loops.
pub(crate) fn get_id<T: Named>(
    connection: &Connection,
    id: &T::Id,
) -> Result<Option<T>, StoreError> {
    get(connection, T::BY_ID, params![id, Option::<ProjectId>::None])
}

pub(crate) fn find_id<T: Named>(connection: &Connection, id: &T::Id) -> Result<T, StoreError> {
    get_id(connection, id)?.ok_or_else(|| StoreError::not_found(T::RESOURCE, id.to_string()))
}
