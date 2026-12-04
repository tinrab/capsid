use std::fmt::Display;

use rusqlite::{Connection, OptionalExtension, Params};
use serde::{Serialize, de::DeserializeOwned};

use crate::{Resource, StoreError};

pub fn encode<T: Serialize + ?Sized>(record: &T) -> Result<String, StoreError> {
    Ok(serde_json::to_string(record)?)
}

pub fn decode<T: DeserializeOwned>(record: &str) -> Result<T, StoreError> {
    Ok(serde_json::from_str(record)?)
}

pub fn get<T: DeserializeOwned>(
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

pub fn find<T: DeserializeOwned>(
    connection: &Connection,
    sql: &str,
    params: impl Params,
    resource: Resource,
    name: impl Display,
) -> Result<T, StoreError> {
    get(connection, sql, params)?.ok_or_else(|| StoreError::not_found(resource, name.to_string()))
}

pub fn list<T: DeserializeOwned>(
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

pub fn values<T: rusqlite::types::FromSql>(
    connection: &Connection,
    sql: &str,
    params: impl Params,
) -> Result<Vec<T>, StoreError> {
    Ok(connection
        .prepare_cached(sql)?
        .query_map(params, |row| row.get::<_, T>(0))?
        .collect::<Result<_, _>>()?)
}

pub fn count(
    connection: &Connection,
    sql: &str,
    params: impl Params,
) -> Result<u64, StoreError> {
    let count: i64 = connection
        .prepare_cached(sql)?
        .query_row(params, |row| row.get(0))?;
    u64::try_from(count).map_err(|_| StoreError::corrupt("negative row count"))
}

pub fn exists(
    connection: &Connection,
    sql: &str,
    params: impl Params,
) -> Result<bool, StoreError> {
    Ok(connection
        .prepare_cached(sql)?
        .query_row(params, |row| row.get(0))?)
}

pub fn ensure_capacity(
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
