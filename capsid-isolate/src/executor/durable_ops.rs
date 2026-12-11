use std::sync::{Arc, Mutex};

use capsid_core::{ErrorReport as _, sync::lock};
use rusqlite::types::Value;
use tokio::{sync::oneshot, task};

use crate::{
    conversion::to_usize,
    executor::{
        failure::{FetchError, ParameterError},
        objects::{Objects, Reset},
        ops::{Inbound, Outbound, bytes, current, pending, set, state, text, throw, uint8_array},
        state::Settled,
    },
    invocation::{Call, HttpRequest, ObjectName},
    storage::{Database, Rows, StorageError},
};

// The largest integer a JavaScript number holds exactly; larger ones come
// back as a BigInt.
const MAX_SAFE_INTEGER: i64 = (1 << 53) - 1;

pub(crate) fn install(scope: &mut v8::PinScope<'_, '_>, ops: v8::Local<v8::Object>) -> Option<()> {
    set(scope, ops, "sql", sql)?;
    set(scope, ops, "kvGet", kv_get)?;
    set(scope, ops, "kvPut", kv_put)?;
    set(scope, ops, "kvDelete", kv_delete)?;
    set(scope, ops, "kvList", kv_list)?;
    set(scope, ops, "exclusive", exclusive)?;
    set(scope, ops, "current", current_invocation)?;
    set(scope, ops, "call", call)?;
    Some(())
}

// The object the running invocation is a request to.
fn object(scope: &mut v8::PinScope<'_, '_>) -> Option<(Arc<Mutex<Objects>>, ObjectName)> {
    let id = current(scope)?;
    let state = state(scope)?;
    let name = state.invocations.get(&id)?.object.clone()?;
    Some((Arc::clone(&state.objects), name))
}

// Runs `f` on the database of the running invocation's object, or throws.
fn with_database<R>(
    scope: &mut v8::PinScope<'_, '_>,
    f: impl FnOnce(&mut Database) -> Result<R, StorageError>,
) -> Option<R> {
    let Some((objects, name)) = object(scope) else {
        throw_error(
            scope,
            "ctx.storage is used only while a request to its durable runs",
        );
        return None;
    };
    let result = lock(&objects).with_database(&name, f);
    match result {
        Ok(value) => Some(value),
        Err(error) => {
            throw_error(scope, &error.report().to_string());
            None
        }
    }
}

// A storage error is the script's to catch, as an Error rather than the
// TypeError of a misused API.
fn throw_error(scope: &v8::PinScope<'_, '_>, message: &str) {
    if let Some(message) = v8::String::new(scope, message) {
        let error = v8::Exception::error(scope, message);
        scope.throw_exception(error);
    }
}

// A SQL parameter. The runtime layer passes integers a number holds exactly
// as BigInt, so a plain number is a real.
fn parameter(
    scope: &v8::PinScope<'_, '_>,
    value: v8::Local<v8::Value>,
) -> Result<Value, ParameterError> {
    if value.is_null_or_undefined() {
        return Ok(Value::Null);
    }

    if value.is_boolean() {
        return Ok(Value::Integer(i64::from(value.boolean_value(scope))));
    }

    if let Ok(big) = v8::Local::<v8::BigInt>::try_from(value) {
        let (integer, lossless) = big.i64_value();
        return if lossless {
            Ok(Value::Integer(integer))
        } else {
            Err(ParameterError::BigInt)
        };
    }

    if value.is_number() {
        return value
            .number_value(scope)
            .map(Value::Real)
            .ok_or(ParameterError::Kind);
    }

    if value.is_string() {
        return Ok(Value::Text(value.to_rust_string_lossy(scope)));
    }

    match bytes(value) {
        Ok(Some(data)) => Ok(Value::Blob(data)),
        _ => Err(ParameterError::Kind),
    }
}

fn parameters(
    scope: &v8::PinScope<'_, '_>,
    value: v8::Local<v8::Value>,
) -> Result<Vec<Value>, ParameterError> {
    if value.is_null_or_undefined() {
        return Ok(Vec::new());
    }

    let Ok(array) = v8::Local::<v8::Array>::try_from(value) else {
        return Err(ParameterError::NotArray);
    };
    (0..array.length())
        .map(|index| {
            let item = array
                .get_index(scope, index)
                .ok_or(ParameterError::Unreadable)?;
            parameter(scope, item)
        })
        .collect()
}

fn column<'s>(scope: &v8::PinScope<'s, '_>, value: Value) -> Option<v8::Local<'s, v8::Value>> {
    Some(match value {
        Value::Null => v8::null(scope).into(),
        Value::Integer(integer) if (-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(&integer) => {
            v8::Number::new(scope, integer as f64).into()
        }
        Value::Integer(integer) => v8::BigInt::new_from_i64(scope, integer).into(),
        Value::Real(real) => v8::Number::new(scope, real).into(),
        Value::Text(text) => v8::String::new(scope, &text)?.into(),
        Value::Blob(data) => uint8_array(scope, data)?.into(),
    })
}

// The rows as an array of objects keyed by column name.
fn rows<'s>(scope: &v8::PinScope<'s, '_>, rows: Rows) -> Option<v8::Local<'s, v8::Array>> {
    let names = rows
        .columns
        .iter()
        .map(|name| v8::String::new(scope, name))
        .collect::<Option<Vec<_>>>()?;
    let mut objects = Vec::with_capacity(rows.rows.len());
    for row in rows.rows {
        let object = v8::Object::new(scope);
        for (name, value) in names.iter().zip(row) {
            let value = column(scope, value)?;
            object.set(scope, (*name).into(), value)?;
        }

        objects.push(object.into());
    }
    Some(v8::Array::new_with_elements(scope, &objects))
}

fn sql(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let query = text(scope, args.get(0));
    let params = match parameters(scope, args.get(1)) {
        Ok(params) => params,
        Err(error) => return throw(scope, &error.to_string()),
    };
    let Some(found) = with_database(scope, |database| database.sql(&query, &params)) else {
        return;
    };
    if let Some(array) = rows(scope, found) {
        rv.set(array.into());
    }
}

fn kv_get(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let key = text(scope, args.get(0));
    let Some(found) = with_database(scope, |database| database.get(&key)) else {
        return;
    };
    if let Some(value) = found.and_then(|value| v8::String::new(scope, &value)) {
        rv.set(value.into());
    }
}

fn kv_put(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _: v8::ReturnValue) {
    let key = text(scope, args.get(0));
    let value = text(scope, args.get(1));
    with_database(scope, |database| database.put(&key, &value));
}

fn kv_delete(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue,
) {
    let key = text(scope, args.get(0));
    if let Some(deleted) = with_database(scope, |database| database.delete(&key)) {
        rv.set(v8::Boolean::new(scope, deleted).into());
    }
}

fn kv_list(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let prefix = text(scope, args.get(0));
    let limit = args.get(1);
    let limit = if limit.is_null_or_undefined() {
        None
    } else {
        match limit
            .uint32_value(scope)
            .and_then(|limit| to_usize(limit, "list limit").ok())
        {
            Some(limit) => Some(limit),
            None => return throw(scope, "a list limit is a count"),
        }
    };
    let Some(pairs) = with_database(scope, |database| database.list(&prefix, limit)) else {
        return;
    };
    let mut entries = Vec::with_capacity(pairs.len());
    for (key, value) in pairs {
        let (Some(key), Some(value)) =
            (v8::String::new(scope, &key), v8::String::new(scope, &value))
        else {
            return;
        };
        entries.push(v8::Array::new_with_elements(scope, &[key.into(), value.into()]).into());
    }

    rv.set(v8::Array::new_with_elements(scope, &entries).into());
}

// `exclusive(true)` closes the object's input gate, and `exclusive(false,
// failed)` opens it again.
fn exclusive(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _: v8::ReturnValue) {
    let begin = args.get(0).boolean_value(scope);
    let failed = args.get(1).boolean_value(scope);
    let Some((objects, name)) = object(scope) else {
        if begin {
            throw_error(
                scope,
                "ctx.exclusive runs only while a request to its durable runs",
            );
        }
        return;
    };
    lock(&objects).exclusive(&name, begin, failed);
}

fn current_invocation(
    scope: &mut v8::PinScope,
    _: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue,
) {
    if let Some(id) = current(scope) {
        rv.set(v8::Integer::new_from_unsigned(scope, id).into());
    }
}

// A wait for the output gate of the running invocation's object, when it is
// a request to one: what it sends waits for its commits.
pub(crate) fn gate(
    scope: &mut v8::PinScope<'_, '_>,
) -> Option<oneshot::Receiver<Result<(), Reset>>> {
    let (objects, name) = object(scope)?;
    lock(&objects).gate(&name)
}

pub(crate) async fn opened(
    gate: Option<oneshot::Receiver<Result<(), Reset>>>,
) -> Result<(), FetchError> {
    let Some(gate) = gate else {
        return Ok(());
    };
    match gate.await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(Reset(reason))) => Err(FetchError::Reset(reason)),
        // The object was dropped with its isolate.
        Err(_) => Err(FetchError::Reset("the durable was closed".to_owned())),
    }
}

// `call(class, key, request, body)` sends a request to an object through a
// binding and settles with the response, as `fetch` does.
fn call(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let class = text(scope, args.get(0));
    let key = text(scope, args.get(1));
    let meta = text(scope, args.get(2));
    let Ok(outbound) = serde_json::from_str::<Outbound>(&meta) else {
        return throw(scope, "invalid durable request");
    };
    let body = match bytes(args.get(3)) {
        Ok(body) => body.unwrap_or_default(),
        Err(error) => return throw(scope, &error.to_string()),
    };
    let invocation = current(scope);
    let Some(state) = state(scope) else {
        return;
    };
    if let Some(invocation) = invocation.and_then(|id| state.invocations.get_mut(&id)) {
        if invocation.subrequests >= invocation.limits.subrequests {
            return throw(scope, "the script made more subrequests than its limit");
        }

        invocation.subrequests += 1;
    }

    let calls = state.calls.clone();
    let gate = gate(scope);
    let Some((promise, reporter)) = pending(scope) else {
        return;
    };
    task::spawn_local(async move {
        if let Err(error) = opened(gate).await {
            return reporter.complete(Err(error));
        }

        let (reply, answer) = oneshot::channel();
        let request = HttpRequest {
            method: outbound.method,
            url: outbound.url.clone(),
            headers: outbound.headers,
            body,
        };
        let sent = calls.send(Call {
            class,
            key,
            request,
            reply,
        });
        let result = match (sent, answer.await) {
            (Ok(()), Ok(Ok(response))) => {
                Inbound::of(&response, outbound.url).map(|meta| Settled::Fetched {
                    meta,
                    body: response.body,
                })
            }
            (Ok(()), Ok(Err((_, message)))) => Err(FetchError::Durable(message)),
            _ => Err(FetchError::Durable(
                "the script host stopped before the durable answered".to_owned(),
            )),
        };
        reporter.complete(result);
    });
    rv.set(promise.into());
}
