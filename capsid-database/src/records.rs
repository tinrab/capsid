use std::fmt::Display;

use rusqlite::{Connection, OptionalExtension, Params, types::FromSql};
use serde::{Serialize, de::DeserializeOwned};

use crate::{Resource, Result, StoreError};

pub fn encode<T: Serialize + ?Sized>(record: &T) -> Result<String> {
    Ok(serde_json::to_string(record)?)
}

pub fn decode<T: DeserializeOwned>(record: &str) -> Result<T> {
    Ok(serde_json::from_str(record)?)
}

pub fn get<T: DeserializeOwned>(
    connection: &Connection,
    sql: &str,
    params: impl Params,
) -> Result<Option<T>> {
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
) -> Result<T> {
    get(connection, sql, params)?.ok_or_else(|| StoreError::not_found(resource, name.to_string()))
}

pub fn list<T: DeserializeOwned>(
    connection: &Connection,
    sql: &str,
    params: impl Params,
) -> Result<Vec<T>> {
    connection
        .prepare_cached(sql)?
        .query_map(params, |row| row.get::<_, String>(0))?
        .map(|record| decode(&record?))
        .collect()
}

pub fn values<T: FromSql>(
    connection: &Connection,
    sql: &str,
    params: impl Params,
) -> Result<Vec<T>> {
    Ok(connection
        .prepare_cached(sql)?
        .query_map(params, |row| row.get::<_, T>(0))?
        .collect::<Result<_, _>>()?)
}

pub fn value<T: FromSql>(
    connection: &Connection,
    sql: &str,
    params: impl Params,
) -> Result<Option<T>> {
    Ok(connection
        .prepare_cached(sql)?
        .query_row(params, |row| row.get(0))
        .optional()?)
}

pub fn count(connection: &Connection, sql: &str, params: impl Params) -> Result<u64> {
    let count: i64 = connection
        .prepare_cached(sql)?
        .query_row(params, |row| row.get(0))?;
    unsigned(count)
}

// SQLite stores integers as `i64`; a negative value where the store wrote an
// unsigned one means the record is damaged.
pub fn unsigned(value: i64) -> Result<u64> {
    u64::try_from(value).map_err(|_| StoreError::corrupt("negative stored integer"))
}

pub fn signed(value: u64) -> Result<i64> {
    i64::try_from(value).map_err(|_| StoreError::invalid("integer exceeds the stored range"))
}

// The value after `current` in a counter stored as an SQLite integer.
pub fn next_sequence(current: u64, counter: &str) -> Result<u64> {
    current
        .checked_add(1)
        .filter(|next| i64::try_from(*next).is_ok())
        .ok_or_else(|| StoreError::quota_exceeded(format!("{counter} exhausted")))
}

// Writes the one row a record lives in; a record that is gone is not found.
pub fn update(
    connection: &Connection,
    sql: &str,
    params: impl Params,
    resource: Resource,
    name: impl Display,
) -> Result<()> {
    match connection.prepare_cached(sql)?.execute(params)? {
        1 => Ok(()),
        0 => Err(StoreError::not_found(resource, name.to_string())),
        _ => Err(StoreError::corrupt("an update matched several records")),
    }
}

pub fn exists(connection: &Connection, sql: &str, params: impl Params) -> Result<bool> {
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
) -> Result<()> {
    if count(connection, sql, params)? >= maximum {
        return Err(full);
    }
    Ok(())
}
