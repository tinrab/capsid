use std::fmt::Display;

use capsid_core::units::{MIB, bytes_usize};
use rusqlite::{Connection, OptionalExtension, Params, Row, types::FromSql};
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
    get(connection, sql, params)?.ok_or_else(|| StoreError::missing(resource, name.to_string()))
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

// Part of a list in the order of its IDs, and the ID to go on after.
#[derive(Debug)]
pub struct Page<T> {
    pub records: Vec<T>,

    pub next: Option<String>,
}

pub const PAGE_RECORDS: usize = 500;

// Below what a client takes in one reply, with room for the last record.
const PAGE_BYTES: usize = bytes_usize(4 * MIB);

// Reads the query's IDs and records until the page is full.
pub fn page<T: DeserializeOwned>(
    connection: &Connection,
    sql: &str,
    params: impl Params,
) -> Result<Page<T>> {
    let mut statement = connection.prepare_cached(sql)?;
    let mut rows = statement.query(params)?;
    let (mut records, mut bytes, mut last) = (Vec::new(), 0, None);
    while let Some(row) = rows.next()? {
        if records.len() >= PAGE_RECORDS || bytes >= PAGE_BYTES {
            return Ok(Page {
                records,
                next: last,
            });
        }

        let record: String = row.get(1)?;
        bytes += record.len();
        records.push(decode(&record)?);
        last = Some(row.get(0)?);
    }
    Ok(Page {
        records,
        next: None,
    })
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

// One row read through `map`, for a query that selects several columns.
pub fn row<T>(
    connection: &Connection,
    sql: &str,
    params: impl Params,
    map: impl FnOnce(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<Option<T>> {
    Ok(connection
        .prepare_cached(sql)?
        .query_row(params, map)
        .optional()?)
}

// The one row a query always returns, such as an aggregate.
pub fn one_row<T>(
    connection: &Connection,
    sql: &str,
    params: impl Params,
    map: impl FnOnce(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<T> {
    Ok(connection.prepare_cached(sql)?.query_row(params, map)?)
}

pub fn rows<T>(
    connection: &Connection,
    sql: &str,
    params: impl Params,
    map: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>> {
    Ok(connection
        .prepare_cached(sql)?
        .query_map(params, map)?
        .collect::<Result<_, _>>()?)
}

pub fn execute(connection: &Connection, sql: &str, params: impl Params) -> Result<usize> {
    Ok(connection.prepare_cached(sql)?.execute(params)?)
}

// The one value a query always returns.
pub fn one<T: FromSql>(connection: &Connection, sql: &str, params: impl Params) -> Result<T> {
    Ok(connection
        .prepare_cached(sql)?
        .query_row(params, |row| row.get(0))?)
}

pub fn count(connection: &Connection, sql: &str, params: impl Params) -> Result<u64> {
    one(connection, sql, params)
}

// Records read with the primary key beside them, for recovery, which refuses
// a row whose record names another key.
pub fn keyed<T: DeserializeOwned, K: Display>(
    connection: &Connection,
    sql: &str,
    key: impl Fn(&T) -> K,
) -> Result<Vec<T>> {
    rows(connection, sql, [], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?
    .into_iter()
    .map(|(id, record)| {
        let record: T = decode(&record)?;
        if key(&record).to_string() != id {
            return Err(StoreError::corrupt(
                "recovery row identity does not match its primary key",
            ));
        }
        Ok(record)
    })
    .collect()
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
    match execute(connection, sql, params)? {
        1 => Ok(()),
        0 => Err(StoreError::missing(resource, name.to_string())),
        _ => Err(StoreError::corrupt("an update matched several records")),
    }
}

pub fn exists(connection: &Connection, sql: &str, params: impl Params) -> Result<bool> {
    one(connection, sql, params)
}

pub fn ensure_capacity(
    connection: &Connection,
    sql: &str,
    params: impl Params,
    maximum: u64,
    full: impl FnOnce() -> StoreError,
) -> Result<()> {
    if count(connection, sql, params)? >= maximum {
        return Err(full());
    }
    Ok(())
}
