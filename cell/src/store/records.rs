use std::{fmt::Display, str::FromStr};

use rusqlite::{Connection, OptionalExtension, Params, ToSql};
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
    target: &Target<T::Id>,
) -> Result<Option<T>, StoreError> {
    match target {
        Target::Id(id) => get(connection, T::BY_ID, [id]),
        Target::Name(name) => get(connection, T::BY_NAME, [name]),
    }
}

pub(crate) fn find_named<T: Named>(
    connection: &Connection,
    target: impl Into<Target<T::Id>>,
) -> Result<T, StoreError> {
    let target = target.into();
    get_named(connection, &target)?
        .ok_or_else(|| StoreError::not_found(T::RESOURCE, target.to_string()))
}
