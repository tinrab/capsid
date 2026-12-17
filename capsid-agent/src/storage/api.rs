use std::{
    io::{Read, Write},
    sync::Arc,
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use capsid_core::{Category, ErrorReport, diagnostic};
use capsid_durable_sqlite::Value;
use capsid_guest::{Error, Result};
use capsid_protocol::guest::{ALARM_PATH, PATH_PREFIX, STORAGE_KV_PATH, STORAGE_SQL_PATH};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as Json};

use crate::storage::Storage;

// As much of a request's head as the agent reads to see where it goes.
const MAX_HEAD_BYTES: usize = 64 * 1024;

const MAX_HEADERS: usize = 64;

// As much as one request to the storage carries: a commit's worth of SQL and
// values.
const MAX_BODY_BYTES: usize = 8 * 1024 * 1024;

const MAX_STATEMENTS: usize = 1024;

const MAX_KEY_BYTES: usize = 2048;

const READ_CHUNK: usize = 8192;

// The start of a request on the guest API, as far as the agent read it.
pub(crate) struct Head {
    // What was read, which goes to the host unchanged when the request isn't
    // the agent's.
    pub(crate) bytes: Vec<u8>,

    // The length of the head within `bytes`, once it is whole.
    length: Option<usize>,

    method: String,

    path: String,

    content_length: Option<usize>,

    chunked: bool,
}

// Reads the head of a request; a head that doesn't parse, or is too long,
// is passed on as it is.
pub(crate) fn read_head(local: &mut impl Read) -> Result<Head> {
    let mut bytes = Vec::new();
    let mut chunk = [0; READ_CHUNK];
    loop {
        let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
        let mut request = httparse::Request::new(&mut headers);
        match request.parse(&bytes) {
            Ok(httparse::Status::Complete(length)) => {
                let header = |name: &str| {
                    request
                        .headers
                        .iter()
                        .find(|header| header.name.eq_ignore_ascii_case(name))
                        .map(|header| String::from_utf8_lossy(header.value).trim().to_owned())
                };
                let content_length = header("content-length")
                    .map(|value| value.parse::<usize>())
                    .transpose()
                    .map_err(|error| Error::invalid("invalid content length").with_source(error))?;
                let chunked = header("transfer-encoding")
                    .is_some_and(|value| value.to_ascii_lowercase().contains("chunked"));
                let (method, path) = (
                    request.method.unwrap_or_default().to_owned(),
                    request.path.unwrap_or_default().to_owned(),
                );
                return Ok(Head {
                    bytes,
                    length: Some(length),
                    method,
                    path,
                    content_length,
                    chunked,
                });
            }
            Ok(httparse::Status::Partial) if bytes.len() < MAX_HEAD_BYTES => {}
            Ok(httparse::Status::Partial) | Err(_) => return Ok(Head::unread(bytes)),
        }

        let read = local.read(&mut chunk)?;
        if read == 0 {
            return Ok(Head::unread(bytes));
        }

        bytes.extend_from_slice(&chunk[..read]);
    }
}

impl Head {
    fn unread(bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            length: None,
            method: String::new(),
            path: String::new(),
            content_length: None,
            chunked: false,
        }
    }

    fn route(&self) -> (&str, Option<&str>) {
        match self.path.split_once('?') {
            Some((path, query)) => (path, Some(query)),
            None => (self.path.as_str(), None),
        }
    }
}

// Whether the agent answers the request itself: the storage and the alarm
// of a durable sandbox.
pub(crate) fn serves(head: &Head) -> bool {
    if head.length.is_none() {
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
pub(crate) fn serve(storage: &Arc<Storage>, head: Head, local: &mut (impl Read + Write)) {
    let answer = body(&head, local).and_then(|body| handle(storage, &head, &body));
    let (status, body) = match answer {
        Ok(Answer { status, body }) => {
            // Storage that answered belongs to a durable sandbox, so its
            // alarm is delivered from now on.
            storage.start_alarms();
            (status, body)
        }
        Err(error) => {
            let body = serde_json::json!({
                "failure": error.category(),
                "reason": error.report().to_string(),
            });
            (error.category().status(), Some(body))
        }
    };
    if let Err(error) = respond(local, status, body.as_ref()) {
        diagnostic::warning!("durable storage response: {}", error.report());
    }
}

fn body(head: &Head, local: &mut impl Read) -> Result<Vec<u8>> {
    if head.chunked {
        return Err(Error::invalid(
            "a request to the durable storage carries a content length",
        ));
    }

    let start = head.length.unwrap_or(head.bytes.len());
    let mut body = head.bytes[start..].to_vec();
    let length = head.content_length.unwrap_or_default();
    if length > MAX_BODY_BYTES {
        return Err(Error::invalid(format!(
            "a request to the durable storage carries at most {MAX_BODY_BYTES} bytes"
        )));
    }

    let mut chunk = [0; READ_CHUNK];
    while body.len() < length {
        let read = local.read(&mut chunk)?;
        if read == 0 {
            return Err(Error::invalid("the request ended before its body"));
        }

        body.extend_from_slice(&chunk[..read]);
    }

    body.truncate(length);
    Ok(body)
}

fn respond(local: &mut impl Write, status: u16, body: Option<&Json>) -> Result<()> {
    let body = match body {
        Some(body) => serde_json::to_vec(body)?,
        None => Vec::new(),
    };
    let mut response = format!(
        "HTTP/1.1 {status} {}\r\nconnection: close\r\ncontent-length: {}\r\n",
        reason(status),
        body.len()
    );
    if !body.is_empty() {
        response.push_str("content-type: application/json\r\n");
    }

    response.push_str("\r\n");
    local.write_all(response.as_bytes())?;
    local.write_all(&body)?;
    local.flush()?;
    Ok(())
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        204 => "No Content",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        503 => "Service Unavailable",
        507 => "Insufficient Storage",
        _ => "Status",
    }
}

struct Answer {
    status: u16,

    body: Option<Json>,
}

impl Answer {
    fn json(body: Json) -> Self {
        Self {
            status: 200,
            body: Some(body),
        }
    }

    fn empty() -> Self {
        Self {
            status: 204,
            body: None,
        }
    }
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
    let method = head.method.as_str();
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
        let mut results = Vec::with_capacity(statements.len());
        for (sql, params) in &statements {
            results.push(database.sql(sql, params)?);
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
