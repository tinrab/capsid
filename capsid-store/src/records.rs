use std::{fmt::Display, str::FromStr};

use capsid_model::ProjectId;
use rusqlite::{Connection, OptionalExtension, Params, ToSql, params};
use serde::{Serialize, de::DeserializeOwned};

use super::{Resource, StoreError, Target};

pub(crate) trait Named: DeserializeOwned {
    type Id: FromStr + ToSql + Display;

    const RESOURCE: Resource;

    const BY_ID: &'static str;

    const BY_NAME: &'static str;
}

pub(crate) fn encode<T: Serialize + ?Sized>(record: &T) -> Result<String, StoreError> {
    Ok(serde_json::to_string(record)?)
}

pub(crate) fn decode<T: DeserializeOwned>(record: &str) -> Result<T, StoreError> {
    Ok(serde_json::from_str(record)?)
}

pub(crate) fn get<T: DeserializeOwned>(
    connection: &Connection,
    sql: &str,
    params: impl Params,
) -> Result<Option<T>, StoreError> {
    connection
        .prepare_cached(sql)?
        .query_row(params, |row| row.get::<_, String>(0))
        .optional()?
        .map(|record| decode(&record))
        .transpose()
}

pub(crate) fn find<T: DeserializeOwned>(
    connection: &Connection,
    sql: &str,
    params: impl Params,
    resource: Resource,
    name: impl Display,
) -> Result<T, StoreError> {
    get(connection, sql, params)?.ok_or_else(|| StoreError::not_found(resource, name.to_string()))
}

pub(crate) fn list<T: DeserializeOwned>(
    connection: &Connection,
    sql: &str,
    params: impl Params,
) -> Result<Vec<T>, StoreError> {
    connection
        .prepare_cached(sql)?
        .query_map(params, |row| row.get::<_, String>(0))?
        .map(|record| decode(&record?))
        .collect()
}

pub(crate) fn values<T: rusqlite::types::FromSql>(
    connection: &Connection,
    sql: &str,
    params: impl Params,
) -> Result<Vec<T>, StoreError> {
    Ok(connection
        .prepare_cached(sql)?
        .query_map(params, |row| row.get::<_, T>(0))?
        .collect::<Result<_, _>>()?)
}

pub(crate) fn count(
    connection: &Connection,
    sql: &str,
    params: impl Params,
) -> Result<u64, StoreError> {
    let count: i64 = connection
        .prepare_cached(sql)?
        .query_row(params, |row| row.get(0))?;
    u64::try_from(count).map_err(|_| StoreError::corrupt("negative row count"))
}

pub(crate) fn exists(
    connection: &Connection,
    sql: &str,
    params: impl Params,
) -> Result<bool, StoreError> {
    Ok(connection
        .prepare_cached(sql)?
        .query_row(params, |row| row.get(0))?)
}

pub(crate) fn ensure_capacity(
    connection: &Connection,
    sql: &str,
    params: impl Params,
    maximum: u64,
    full: StoreError,
) -> Result<(), StoreError> {
    if count(connection, sql, params)? >= maximum {
        return Err(full);
    }
    Ok(())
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
