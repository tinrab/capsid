use std::sync::{Arc, Mutex};

use capsid_core::{ErrorReport as _, sync::lock};
use capsid_model::{
    function::{MAX_STEP_BYTES, StepName},
    time::UnixMillis,
};
use tokio::{sync::oneshot, task};

use crate::{
    conversion::to_usize,
    executor::{
        body_ops::until,
        failure::{FetchError, ParameterError},
        limits,
        objects::{Objects, Reset},
        ops::{
            Inbound, Outbound, bytes, current, number, pending, set, state, text, throw,
            uint8_array,
        },
        state::Settled,
    },
    invocation::{Call, HttpRequest, ObjectName},
    sockets::{
        Accepted, CLOSE_NORMAL, MAX_MESSAGE_BYTES, MAX_TAG_BYTES, MAX_TAGS, Outgoing, parse_id,
    },
    storage::{Database, Rows, StorageError, Value},
};

// The largest integer a JavaScript number holds exactly; larger ones come
// back as a BigInt.
const MAX_SAFE_INTEGER: i64 = (1 << 53) - 1;

// A close frame's reason fits in its 125 bytes after the code.
const MAX_CLOSE_REASON_BYTES: usize = 123;

pub(crate) fn install(scope: &mut v8::PinScope<'_, '_>, ops: v8::Local<v8::Object>) -> Option<()> {
    set(scope, ops, "sql", sql)?;
    set(scope, ops, "kvGet", kv_get)?;
    set(scope, ops, "kvPut", kv_put)?;
    set(scope, ops, "kvDelete", kv_delete)?;
    set(scope, ops, "kvList", kv_list)?;
    set(scope, ops, "stepGet", step_get)?;
    set(scope, ops, "stepPut", step_put)?;
    set(scope, ops, "stepDelete", step_delete)?;
    set(scope, ops, "exclusiveBegin", exclusive_begin)?;
    set(scope, ops, "exclusiveEnd", exclusive_end)?;
    set(scope, ops, "exclusiveFail", exclusive_fail)?;
    set(scope, ops, "alarmGet", alarm_get)?;
    set(scope, ops, "alarmSet", alarm_set)?;
    set(scope, ops, "socketAccept", socket_accept)?;
    set(scope, ops, "socketSend", socket_send)?;
    set(scope, ops, "socketClose", socket_close)?;
    set(scope, ops, "socketList", socket_list)?;
    set(scope, ops, "socketAttachment", socket_attachment)?;
    set(scope, ops, "socketAttach", socket_attach)?;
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

// The object of the running invocation, or a thrown error that names
// `what` when there is none.
fn running(
    scope: &mut v8::PinScope<'_, '_>,
    what: &str,
) -> Option<(Arc<Mutex<Objects>>, ObjectName)> {
    let found = object(scope);
    if found.is_none() {
        throw_error(
            scope,
            &format!("{what} is used only while an event of its durable runs"),
        );
    }
    found
}

// Runs `f` on the database of the running invocation's object, or throws.
fn with_database<R>(
    scope: &mut v8::PinScope<'_, '_>,
    f: impl FnOnce(&mut Database) -> Result<R, StorageError>,
) -> Option<R> {
    let (objects, name) = running(scope, "ctx.storage")?;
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
        Err(error) => return throw(scope, &error.report().to_string()),
    };
    // V8 can't interrupt a statement, so SQLite watches the turn's CPU time.
    let Some(found) = with_database(scope, |database| {
        database.sql(&query, &params, limits::is_cpu_spent)
    }) else {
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

// A step's name as a call's steps have it, or a thrown TypeError.
fn step_name(scope: &mut v8::PinScope, value: v8::Local<v8::Value>) -> Option<String> {
    let name = text(scope, value);
    match StepName::create(name.clone()) {
        Ok(_) => Some(name),
        Err(error) => {
            throw(scope, &error.report().to_string());
            None
        }
    }
}

fn step_get(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue,
) {
    let Some(name) = step_name(scope, args.get(0)) else {
        return;
    };
    let Some(found) = with_database(scope, |database| database.step(&name)) else {
        return;
    };
    if let Some(value) = found.and_then(|value| v8::String::new(scope, &value)) {
        rv.set(value.into());
    }
}

fn step_put(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _: v8::ReturnValue) {
    let Some(name) = step_name(scope, args.get(0)) else {
        return;
    };
    let value = text(scope, args.get(1));
    if value.len() > MAX_STEP_BYTES {
        return throw(
            scope,
            &format!("a step's result holds at most {MAX_STEP_BYTES} bytes of JSON"),
        );
    }

    with_database(scope, |database| database.record_step(&name, &value));
}

fn step_delete(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue,
) {
    let Some(name) = step_name(scope, args.get(0)) else {
        return;
    };
    if let Some(deleted) = with_database(scope, |database| database.delete_step(&name)) {
        rv.set(v8::Boolean::new(scope, deleted).into());
    }
}

// `exclusiveBegin()` closes the object's input gate, `exclusiveEnd()` opens it
// again, and `exclusiveFail()` ends a section that threw.
fn exclusive_begin(scope: &mut v8::PinScope, _: v8::FunctionCallbackArguments, _: v8::ReturnValue) {
    if let Some((objects, name)) = running(scope, "ctx.exclusive") {
        lock(&objects).begin_exclusive(&name);
    }
}

fn exclusive_end(scope: &mut v8::PinScope, _: v8::FunctionCallbackArguments, _: v8::ReturnValue) {
    if let Some((objects, name)) = object(scope) {
        lock(&objects).end_exclusive(&name);
    }
}

fn exclusive_fail(scope: &mut v8::PinScope, _: v8::FunctionCallbackArguments, _: v8::ReturnValue) {
    if let Some((objects, name)) = object(scope) {
        lock(&objects).fail_exclusive(&name);
    }
}

fn alarm_get(scope: &mut v8::PinScope, _: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let Some((objects, name)) = running(scope, "ctx.alarm") else {
        return;
    };
    let result = lock(&objects).alarm(&name);
    match result {
        Ok(Some(at)) => rv.set(v8::Number::new(scope, at.as_ms() as f64).into()),
        Ok(None) => rv.set(v8::null(scope).into()),
        Err(error) => throw_error(scope, &error.report().to_string()),
    }
}

// `alarmSet(time)` sets the alarm to a time in milliseconds since the Unix
// epoch, and `alarmSet(null)` clears it.
fn alarm_set(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _: v8::ReturnValue) {
    let value = args.get(0);
    let at = if value.is_null_or_undefined() {
        None
    } else {
        // Fractions of a millisecond are dropped, as `Date` does.
        let time = value
            .integer_value(scope)
            .filter(|time| (0..=MAX_SAFE_INTEGER).contains(time))
            .and_then(|time| u64::try_from(time).ok());
        let Some(time) = time else {
            return throw(scope, "an alarm time is milliseconds since the Unix epoch");
        };
        Some(UnixMillis::from_ms(time))
    };
    let Some((objects, name)) = running(scope, "ctx.alarm") else {
        return;
    };
    let result = lock(&objects).set_alarm(&name, at);
    if let Err(error) = result {
        throw_error(scope, &error.report().to_string());
    }
}

// `socketAccept(tags, attachment)` accepts a socket for the running
// object, with its tags as a JSON array and its attachment as JSON text,
// and returns its ID.
fn socket_accept(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue,
) {
    let Ok(tags) = serde_json::from_str::<Vec<String>>(&text(scope, args.get(0))) else {
        return throw(scope, "socket tags are an array of strings");
    };
    if tags.len() > MAX_TAGS || tags.iter().any(|tag| tag.len() > MAX_TAG_BYTES) {
        return throw(
            scope,
            &format!("a socket has at most {MAX_TAGS} tags of at most {MAX_TAG_BYTES} bytes each"),
        );
    }

    let attachment = optional_text(scope, args.get(1));
    let Some((objects, name)) = running(scope, "ctx.sockets") else {
        return;
    };
    let accepted = {
        let objects = lock(&objects);
        objects.table.get(&name).map(|object| {
            let address = &object.address;
            objects.sockets.accept(
                address.class,
                &name,
                address.shard,
                address.limits.sockets,
                Accepted { tags, attachment },
            )
        })
    };
    match accepted {
        Some(Ok(id)) => {
            if let Some(id) = v8::String::new(scope, &id.to_string()) {
                rv.set(id.into());
            }
        }
        Some(Err(error)) => throw_error(scope, &error.report().to_string()),
        None => throw_error(scope, "the durable was closed"),
    }
}

fn optional_text(scope: &v8::PinScope<'_, '_>, value: v8::Local<v8::Value>) -> Option<String> {
    (!value.is_null_or_undefined()).then(|| text(scope, value))
}

// The running object and one of its sockets, by the ID its code holds.
fn own_socket(
    scope: &mut v8::PinScope<'_, '_>,
    id: v8::Local<v8::Value>,
) -> Option<(Arc<Mutex<Objects>>, ObjectName, u64)> {
    let id = parse_id(&text(scope, id));
    let (objects, name) = running(scope, "a socket")?;
    let Some(id) = id else {
        throw(scope, "invalid socket ID");
        return None;
    };
    Some((objects, name, id))
}

// `socketSend(id, data)` sends a string or bytes once the object's writes
// before it are durable; a closed socket takes nothing.
fn socket_send(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _: v8::ReturnValue) {
    let data = args.get(1);
    let outgoing = if data.is_string() {
        Outgoing::Text(text(scope, data))
    } else {
        match bytes(data) {
            Ok(Some(data)) => Outgoing::Binary(data),
            _ => return throw(scope, "a socket sends a string or bytes"),
        }
    };
    if outgoing.length() > MAX_MESSAGE_BYTES {
        return throw(
            scope,
            &format!("a socket message is at most {MAX_MESSAGE_BYTES} bytes"),
        );
    }

    let Some((objects, name, id)) = own_socket(scope, args.get(0)) else {
        return;
    };
    let mut objects = lock(&objects);
    if objects.sockets.owns(&name, id) {
        objects.send(&name, id, outgoing);
    }
}

// `socketClose(id, code, reason)` closes a socket after what the object
// sent before.
fn socket_close(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _: v8::ReturnValue) {
    let code = args
        .get(1)
        .uint32_value(scope)
        .and_then(|code| u16::try_from(code).ok())
        .filter(|code| *code == CLOSE_NORMAL || (3000..=4999).contains(code));
    let Some(code) = code else {
        return throw(scope, "a close code is 1000 or from 3000 to 4999");
    };

    let reason = text(scope, args.get(2));
    if reason.len() > MAX_CLOSE_REASON_BYTES {
        return throw(
            scope,
            &format!("a close reason is at most {MAX_CLOSE_REASON_BYTES} bytes"),
        );
    }

    let Some((objects, name, id)) = own_socket(scope, args.get(0)) else {
        return;
    };
    let mut objects = lock(&objects);
    if objects.sockets.owns(&name, id) {
        objects.send(&name, id, Outgoing::Close { code, reason });
    }
}

// `socketList(tag)` returns the running object's sockets as JSON, those
// with `tag` when one is given.
fn socket_list(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue,
) {
    let tag = optional_text(scope, args.get(0));
    let Some((objects, name)) = running(scope, "ctx.sockets") else {
        return;
    };
    let listed = lock(&objects).sockets.list(&name, tag.as_deref());
    let encoded = match serde_json::to_string(&listed) {
        Ok(encoded) => encoded,
        Err(error) => return throw_error(scope, &error.report().to_string()),
    };
    if let Some(encoded) = v8::String::new(scope, &encoded) {
        rv.set(encoded.into());
    }
}

fn socket_attachment(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue,
) {
    let Some((objects, name, id)) = own_socket(scope, args.get(0)) else {
        return;
    };
    let attachment = lock(&objects).sockets.attachment(&name, id);
    if let Some(attachment) = attachment.and_then(|text| v8::String::new(scope, &text)) {
        rv.set(attachment.into());
    }
}

// `socketAttach(id, json)` keeps JSON with the socket across evictions, or
// clears it.
fn socket_attach(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _: v8::ReturnValue,
) {
    let attachment = optional_text(scope, args.get(1));
    let Some((objects, name, id)) = own_socket(scope, args.get(0)) else {
        return;
    };
    let result = lock(&objects).sockets.set_attachment(&name, id, attachment);
    if let Err(error) = result {
        throw_error(scope, &error.report().to_string());
    }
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

// `call(number, class, key, request, body)` sends a request to an object
// through a binding and settles with the response, as `fetch` does. Its body
// is bytes, which the host can send again while a shard moves.
fn call(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let number = number(scope, &args, 0);
    let class = text(scope, args.get(1));
    let key = text(scope, args.get(2));
    let meta = text(scope, args.get(3));
    let Ok(outbound) = serde_json::from_str::<Outbound>(&meta) else {
        return throw(scope, "invalid durable request");
    };
    let body = match bytes(args.get(4)) {
        Ok(body) => body.unwrap_or_default(),
        Err(error) => return throw(scope, &error.report().to_string()),
    };
    let invocation = current(scope);
    let Some(state) = state(scope) else {
        return;
    };
    if let Err(error) = state.count_subrequest(invocation) {
        return throw(scope, &error.report().to_string());
    }

    let cancelled = state.cancelled(number);
    let calls = state.calls.clone();
    let gate = gate(scope);
    let Some((promise, reporter)) = pending(scope) else {
        return;
    };
    task::spawn_local(async move {
        let called = async {
            opened(gate).await?;
            let (reply, answer) = oneshot::channel();
            let request = HttpRequest {
                method: outbound.method,
                url: outbound.url.clone(),
                headers: outbound.headers,
                body: body.into(),
            };
            let sent = calls.send(Call {
                class,
                key,
                request,
                reply,
            });
            match (sent, answer.await) {
                (Ok(()), Ok(Ok(response))) => Ok(Settled::Fetched {
                    number,
                    meta: Inbound::of(&response, outbound.url)?,
                    body: response.body,
                }),
                (Ok(()), Ok(Err((_, message)))) => Err(FetchError::Durable(message)),
                _ => Err(FetchError::Durable(
                    "the script host stopped before the durable answered".to_owned(),
                )),
            }
        };
        reporter.complete(until(cancelled, called).await);
    });
    rv.set(promise.into());
}
