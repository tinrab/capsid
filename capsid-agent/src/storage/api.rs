use std::{
    io::{Read, Write},
    sync::Arc,
    time::{Duration, Instant},
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use capsid_core::{Category, ErrorReport, diagnostic};
use capsid_durable_sqlite::Value;
use capsid_guest::{Error, Result};
use capsid_protocol::guest::{ALARM_PATH, PATH_PREFIX, STORAGE_KV_PATH, STORAGE_SQL_PATH};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as Json};

use crate::{
    local_api::{Answer, Head, body, reply},
    storage::Storage,
};

// As much as one request to the storage carries: a commit's worth of SQL and
// values.
const MAX_BODY_BYTES: usize = 8 * 1024 * 1024;

const MAX_STATEMENTS: usize = 1024;

const MAX_KEY_BYTES: usize = 2048;

// How long the statements of one batch may run; every other request to the
// storage waits for them.
const SQL_TIMEOUT: Duration = Duration::from_secs(30);

// Whether the agent answers the request itself: the storage and the alarm
// of a durable sandbox.
pub(crate) fn serves(head: &Head) -> bool {
    if !head.whole() {
        return false;
    }

    let (path, _) = head.route();
    let Some(path) = path.strip_prefix(PATH_PREFIX) else {
        return false;
    };
    path == STORAGE_SQL_PATH
        || path == ALARM_PATH
        || path == STORAGE_KV_PATH
        || path
            .strip_prefix(STORAGE_KV_PATH)
            .is_some_and(|rest| rest.starts_with('/'))
}

// Answers one request to the storage, then closes the connection.
pub(crate) fn serve(storage: &Arc<Storage>, head: &Head, local: &mut (impl Read + Write)) {
    let answer = body(head, local, MAX_BODY_BYTES).and_then(|body| handle(storage, head, &body));
    // Storage that answered belongs to a durable sandbox, so its alarm is
    // delivered from now on.
    if answer.is_ok()
        && let Err(error) = storage.start_alarms()
    {
        diagnostic::warning!("durable alarm: {}", error.report());
    }

    reply(local, answer);
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    statements: Vec<Statement>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Statement {
    sql: String,

    #[serde(default)]
    params: Vec<Json>,
}

#[derive(Serialize)]
struct Rows {
    columns: Vec<String>,

    rows: Vec<Vec<Json>>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Alarm {
    time: Option<u64>,
}

#[derive(Serialize)]
struct Entry {
    key: String,

    value: Json,
}

fn handle(storage: &Storage, head: &Head, body: &[u8]) -> Result<Answer> {
    let (path, query) = head.route();
    let path = path.strip_prefix(PATH_PREFIX).unwrap_or(path);
    let method = head.method();
    if path == STORAGE_SQL_PATH {
        return match method {
            "POST" => sql(storage, &serde_json::from_slice(body)?),
            _ => Err(not_allowed()),
        };
    }

    if path == ALARM_PATH {
        return match method {
            "GET" => Ok(Answer::json(serde_json::to_value(Alarm {
                time: storage.alarm()?,
            })?)),
            "PUT" => {
                let alarm: Alarm = serde_json::from_slice(body)?;
                let time = alarm
                    .time
                    .ok_or_else(|| Error::invalid("an alarm has a time; DELETE clears it"))?;
                storage.set_alarm(Some(time))?;
                Ok(Answer::empty())
            }
            "DELETE" => {
                storage.set_alarm(None)?;
                Ok(Answer::empty())
            }
            _ => Err(not_allowed()),
        };
    }

    if path == STORAGE_KV_PATH {
        return match method {
            "GET" => list(storage, query),
            _ => Err(not_allowed()),
        };
    }

    let key = path
        .strip_prefix(STORAGE_KV_PATH)
        .and_then(|rest| rest.strip_prefix('/'))
        .ok_or_else(|| Error::not_found("unknown durable storage path"))?;
    let key = decode(key, false)?;
    if key.is_empty() || key.len() > MAX_KEY_BYTES {
        return Err(Error::invalid(format!(
            "a storage key holds 1 to {MAX_KEY_BYTES} bytes"
        )));
    }

    match method {
        "GET" => match storage.read(|database| database.get(&key))? {
            Some(value) => Ok(Answer::json(serde_json::from_str(&value)?)),
            None => Err(Error::not_found(format!("no stored value for key {key}"))),
        },
        "PUT" => {
            let value: Json = serde_json::from_slice(body)?;
            let text = serde_json::to_string(&value)?;
            storage.write(|database| database.put(&key, &text))?;
            Ok(Answer::empty())
        }
        "DELETE" => {
            let deleted = storage.write(|database| database.delete(&key))?;
            Ok(Answer::json(serde_json::json!({"deleted": deleted})))
        }
        _ => Err(not_allowed()),
    }
}

fn not_allowed() -> Error {
    Error::failure(
        Category::Unsupported,
        "the durable storage path takes no such method",
    )
}

// Runs every statement in one transaction, committed at the replicas before
// the rows come back.
fn sql(storage: &Storage, batch: &Batch) -> Result<Answer> {
    if batch.statements.is_empty() || batch.statements.len() > MAX_STATEMENTS {
        return Err(Error::invalid(format!(
            "a batch holds 1 to {MAX_STATEMENTS} statements"
        )));
    }

    let mut statements = Vec::with_capacity(batch.statements.len());
    for statement in &batch.statements {
        let params = statement
            .params
            .iter()
            .map(parameter)
            .collect::<Result<Vec<_>>>()?;
        statements.push((statement.sql.as_str(), params));
    }

    let results = storage.write(|database| {
        let deadline = Instant::now() + SQL_TIMEOUT;
        let mut results = Vec::with_capacity(statements.len());
        for (sql, params) in &statements {
            results.push(database.sql(sql, params, move || Instant::now() >= deadline)?);
        }
        Ok(results)
    })?;
    let results: Vec<Rows> = results
        .into_iter()
        .map(|rows| Rows {
            columns: rows.columns,
            rows: rows
                .rows
                .into_iter()
                .map(|row| row.into_iter().map(value).collect())
                .collect(),
        })
        .collect();
    Ok(Answer::json(serde_json::json!({ "results": results })))
}

fn list(storage: &Storage, query: Option<&str>) -> Result<Answer> {
    let (mut prefix, mut limit) = (String::new(), None);
    for pair in query
        .unwrap_or_default()
        .split('&')
        .filter(|pair| !pair.is_empty())
    {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        match name {
            "prefix" => prefix = decode(value, true)?,
            "limit" => {
                limit = Some(
                    value
                        .parse::<usize>()
                        .map_err(|error| Error::invalid("invalid limit").with_source(error))?,
                );
            }
            _ => return Err(Error::invalid(format!("unknown list parameter {name}"))),
        }
    }

    let pairs = storage.read(|database| database.list(&prefix, limit))?;
    let mut entries = Vec::with_capacity(pairs.len());
    for (key, value) in pairs {
        entries.push(Entry {
            key,
            value: serde_json::from_str(&value)?,
        });
    }
    Ok(Answer::json(serde_json::json!({ "entries": entries })))
}

// A JSON parameter as SQLite takes it: a blob is `{"blob": "<base64>"}`.
fn parameter(json: &Json) -> Result<Value> {
    Ok(match json {
        Json::Null => Value::Null,
        Json::Bool(value) => Value::Integer(i64::from(*value)),
        Json::Number(number) => match number.as_i64() {
            Some(integer) => Value::Integer(integer),
            None => Value::Real(
                number
                    .as_f64()
                    .ok_or_else(|| Error::invalid("a number SQLite can't hold"))?,
            ),
        },
        Json::String(text) => Value::Text(text.clone()),
        Json::Object(object) => match object.get("blob") {
            Some(Json::String(encoded)) if object.len() == 1 => Value::Blob(
                STANDARD
                    .decode(encoded)
                    .map_err(|error| Error::invalid("invalid base64 blob").with_source(error))?,
            ),
            _ => return Err(Error::invalid("a parameter object is {\"blob\": base64}")),
        },
        Json::Array(_) => return Err(Error::invalid("a parameter is no array")),
    })
}

fn value(value: Value) -> Json {
    match value {
        Value::Null => Json::Null,
        Value::Integer(integer) => Json::from(integer),
        Value::Real(real) => Json::from(real),
        Value::Text(text) => Json::String(text),
        Value::Blob(bytes) => {
            let mut object = Map::new();
            object.insert("blob".to_owned(), Json::String(STANDARD.encode(bytes)));
            Json::Object(object)
        }
    }
}

// Decodes a percent-encoded path segment, or a query value, in which `+` is
// a space.
fn decode(text: &str, query: bool) -> Result<String> {
    let bytes = text.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        match bytes[at] {
            b'%' => {
                let pair = text
                    .get(at + 1..at + 3)
                    .ok_or_else(|| Error::invalid("a percent sign ends the key"))?;
                decoded.push(u8::from_str_radix(pair, 16).map_err(|error| {
                    Error::invalid("invalid percent escape").with_source(error)
                })?);
                at += 3;
            }
            b'+' if query => {
                decoded.push(b' ');
                at += 1;
            }
            byte => {
                decoded.push(byte);
                at += 1;
            }
        }
    }
    String::from_utf8(decoded).map_err(|error| Error::invalid("a key is UTF-8").with_source(error))
}
