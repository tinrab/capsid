use std::time::Duration;

use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256, Sha384, Sha512};
use tokio::sync::mpsc;

use crate::{
    executor::state::{Completion, MAX_TIMERS, Settled, Signal, State},
    invocation::HttpResponse,
};

// The most a fetched response body may hold.
const MAX_FETCH_BYTES: usize = 32 * 1024 * 1024;

// The longest single timer.
const MAX_SLEEP_MS: u64 = 24 * 60 * 60 * 1000;

const MAX_RANDOM_BYTES: usize = 65_536;

// The headers a fetch never forwards: the client sets them itself.
const SKIPPED_HEADERS: [&str; 5] = [
    "connection",
    "content-length",
    "host",
    "keep-alive",
    "transfer-encoding",
];

#[derive(Deserialize)]
struct Outbound {
    method: String,

    url: String,

    headers: Vec<(String, String)>,

    redirect: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Inbound {
    status: u16,

    status_text: String,

    headers: Vec<(String, String)>,

    url: String,

    redirected: bool,
}

#[derive(Serialize)]
struct UrlParts {
    href: String,
    origin: String,
    protocol: String,
    username: String,
    password: String,
    host: String,
    hostname: String,
    port: String,
    pathname: String,
    search: String,
    hash: String,
}

// The object of native functions the runtime layer receives.
pub(crate) fn install<'s>(scope: &mut v8::PinScope<'s, '_>) -> Option<v8::Local<'s, v8::Object>> {
    let ops = v8::Object::new(scope);
    set(scope, ops, "log", log)?;
    set(scope, ops, "respond", respond)?;
    set(scope, ops, "fail", fail)?;
    set(scope, ops, "done", done)?;
    set(scope, ops, "fetch", fetch)?;
    set(scope, ops, "sleep", sleep)?;
    set(scope, ops, "encode", encode)?;
    set(scope, ops, "decode", decode)?;
    set(scope, ops, "random", random)?;
    set(scope, ops, "digest", digest)?;
    set(scope, ops, "url", url)?;
    Some(ops)
}

fn set(
    scope: &mut v8::PinScope<'_, '_>,
    target: v8::Local<v8::Object>,
    name: &str,
    callback: impl v8::MapFnTo<v8::FunctionCallback>,
) -> Option<()> {
    let function = v8::Function::new(scope, callback)?;
    let key = v8::String::new(scope, name)?;
    target.set(scope, key.into(), function.into())?;
    Some(())
}

fn throw(scope: &mut v8::PinScope<'_, '_>, message: &str) {
    if let Some(message) = v8::String::new(scope, message) {
        let error = v8::Exception::type_error(scope, message);
        scope.throw_exception(error);
    }
}

fn text(scope: &mut v8::PinScope<'_, '_>, value: v8::Local<v8::Value>) -> String {
    value.to_rust_string_lossy(scope)
}

// The bytes of a view argument, or none for null and undefined.
fn bytes(value: v8::Local<v8::Value>) -> Result<Option<Vec<u8>>, &'static str> {
    if value.is_null_or_undefined() {
        return Ok(None);
    }

    let view = v8::Local::<v8::ArrayBufferView>::try_from(value).map_err(|_| "expected bytes")?;
    let mut data = vec![0; view.byte_length()];
    view.copy_contents(&mut data);
    Ok(Some(data))
}

pub(crate) fn uint8_array<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    data: Vec<u8>,
) -> Option<v8::Local<'s, v8::Uint8Array>> {
    let length = data.len();
    let store = v8::ArrayBuffer::new_backing_store_from_vec(data).make_shared();
    let buffer = v8::ArrayBuffer::with_backing_store(scope, &store);
    v8::Uint8Array::new(scope, buffer, 0, length)
}

// The invocation whose code is running: the runtime sets it before each event
// and promise continuations carry it.
pub(crate) fn current(scope: &mut v8::PinScope<'_, '_>) -> Option<u32> {
    let marker = scope.get_continuation_preserved_embedder_data();
    marker
        .is_uint32()
        .then(|| marker.uint32_value(scope))
        .flatten()
}

fn state<'a>(scope: &'a mut v8::PinScope<'_, '_>) -> Option<&'a mut State> {
    scope.get_slot_mut::<State>()
}

fn log(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _: v8::ReturnValue) {
    let level = text(scope, args.get(0));
    let message = text(scope, args.get(1));
    let invocation = current(scope);
    if let Some(state) = state(scope)
        && let Some(invocation) = invocation.and_then(|id| state.invocations.get_mut(&id))
    {
        invocation.log(level, message);
    }
}

fn respond(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _: v8::ReturnValue) {
    let id = args.get(0).uint32_value(scope).unwrap_or_default();
    let status = args.get(1).uint32_value(scope).unwrap_or(500);
    let headers = text(scope, args.get(2));
    let Ok(headers) = serde_json::from_str::<Vec<(String, String)>>(&headers) else {
        return throw(scope, "invalid response headers");
    };
    let body = match bytes(args.get(3)) {
        Ok(body) => body.unwrap_or_default(),
        Err(message) => return throw(scope, message),
    };
    if let Some(state) = state(scope) {
        state.signals.push(Signal::Respond {
            id,
            response: HttpResponse {
                status: u16::try_from(status).unwrap_or(500),
                headers,
                body,
            },
        });
    }
}

fn fail(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _: v8::ReturnValue) {
    let id = args.get(0).uint32_value(scope).unwrap_or_default();
    let error = text(scope, args.get(1));
    if let Some(state) = state(scope) {
        state.signals.push(Signal::Fail { id, error });
    }
}

fn done(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _: v8::ReturnValue) {
    let id = args.get(0).uint32_value(scope).unwrap_or_default();
    if let Some(state) = state(scope) {
        state.signals.push(Signal::Done { id });
    }
}

// Registers a promise that an async op settles later, on the event loop.
fn pending<'s>(
    scope: &mut v8::PinScope<'s, '_>,
) -> Option<(v8::Local<'s, v8::Promise>, u32, Reporter)> {
    let resolver = v8::PromiseResolver::new(scope)?;
    let promise = resolver.get_promise(scope);
    let global = v8::Global::new(scope, resolver);
    let invocation = current(scope);
    let state = state(scope)?;
    let id = state.next_promise;
    state.next_promise = state.next_promise.wrapping_add(1);
    state.promises.insert(id, global);
    Some((
        promise,
        id,
        Reporter {
            key: state.key.clone(),
            invocation,
            completions: state.completions.clone(),
        },
    ))
}

// What a spawned op needs to report back.
struct Reporter {
    key: ContentDigest,

    invocation: Option<u32>,

    completions: mpsc::UnboundedSender<Completion>,
}

impl Reporter {
    fn complete(self, promise: u32, result: Result<Settled, String>) {
        let _ = self.completions.send(Completion {
            key: self.key,
            promise,
            invocation: self.invocation,
            result,
        });
    }
}

fn sleep(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let milliseconds = args
        .get(0)
        .integer_value(scope)
        .unwrap_or_default()
        .clamp(0, i64::try_from(MAX_SLEEP_MS).unwrap_or(i64::MAX));
    let full = state(scope).is_some_and(|state| state.timers >= MAX_TIMERS);
    if full {
        return throw(scope, "too many timers are pending");
    }

    let Some((promise, id, reporter)) = pending(scope) else {
        return;
    };
    if let Some(state) = state(scope) {
        state.timers += 1;
    }
    tokio::task::spawn_local(async move {
        tokio::time::sleep(Duration::from_millis(milliseconds.unsigned_abs())).await;
        reporter.complete(id, Ok(Settled::Slept));
    });
    rv.set(promise.into());
}

fn fetch(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let meta = text(scope, args.get(0));
    let Ok(outbound) = serde_json::from_str::<Outbound>(&meta) else {
        return throw(scope, "invalid fetch request");
    };
    let body = match bytes(args.get(1)) {
        Ok(body) => body,
        Err(message) => return throw(scope, message),
    };
    let invocation = current(scope);
    let Some(state) = state(scope) else {
        return;
    };
    // The count is checked before the request leaves, so a script past its
    // limit sends nothing.
    let limit = state.limits.subrequests;
    if let Some(invocation) = invocation.and_then(|id| state.invocations.get_mut(&id)) {
        if invocation.subrequests >= limit {
            return throw(scope, "the script made more subrequests than its limit");
        }
        invocation.subrequests += 1;
    }
    let client = if outbound.redirect == "follow" {
        state.clients.follow.clone()
    } else {
        state.clients.manual.clone()
    };
    let Some((promise, id, reporter)) = pending(scope) else {
        return;
    };
    tokio::task::spawn_local(async move {
        let result = perform(client, outbound, body).await;
        reporter.complete(id, result);
    });
    rv.set(promise.into());
}

async fn perform(
    client: reqwest::Client,
    outbound: Outbound,
    body: Option<Vec<u8>>,
) -> Result<Settled, String> {
    let method = reqwest::Method::from_bytes(outbound.method.as_bytes())
        .map_err(|_| format!("{} is not a valid method", outbound.method))?;
    let url = reqwest::Url::parse(&outbound.url).map_err(|error| error.to_string())?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(format!(
            "fetch supports http and https, not {}",
            url.scheme()
        ));
    }

    let mut request = client.request(method, url.clone());
    for (name, value) in &outbound.headers {
        if !SKIPPED_HEADERS.contains(&name.as_str()) {
            request = request.header(name.as_str(), value.as_str());
        }
    }
    if let Some(body) = body {
        request = request.body(body);
    }

    let mut response = request
        .send()
        .await
        .map_err(|error| format!("fetch failed: {}", describe(&error)))?;
    let mut data = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| format!("fetch failed: {}", describe(&error)))?
    {
        if data.len() + chunk.len() > MAX_FETCH_BYTES {
            return Err(format!(
                "the response body is larger than {MAX_FETCH_BYTES} bytes"
            ));
        }
        data.extend_from_slice(&chunk);
    }

    let status = response.status();
    let inbound = Inbound {
        status: status.as_u16(),
        status_text: status.canonical_reason().unwrap_or_default().to_owned(),
        headers: response
            .headers()
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_owned(),
                    String::from_utf8_lossy(value.as_bytes()).into_owned(),
                )
            })
            .collect(),
        redirected: *response.url() != url,
        url: response.url().to_string(),
    };
    let meta = serde_json::to_string(&inbound).map_err(|error| error.to_string())?;
    Ok(Settled::Fetched { meta, body: data })
}

// The error and its causes, which name what failed: a refused connection or a
// certificate, say.
fn describe(error: &dyn std::error::Error) -> String {
    let mut message = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    message
}

fn encode(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let value = text(scope, args.get(0));
    if let Some(array) = uint8_array(scope, value.into_bytes()) {
        rv.set(array.into());
    }
}

fn decode(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let data = match bytes(args.get(0)) {
        Ok(data) => data.unwrap_or_default(),
        Err(message) => return throw(scope, message),
    };
    let fatal = args.get(1).boolean_value(scope);
    let text = if fatal {
        match String::from_utf8(data) {
            Ok(text) => text,
            Err(_) => return throw(scope, "the data is not valid UTF-8"),
        }
    } else {
        String::from_utf8_lossy(&data).into_owned()
    };
    if let Some(value) = v8::String::new(scope, &text) {
        rv.set(value.into());
    }
}

fn random(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let length = args.get(0).uint32_value(scope).unwrap_or_default() as usize;
    if length > MAX_RANDOM_BYTES {
        return throw(scope, "too many random bytes");
    }

    let mut data = vec![0; length];
    let mut filled = 0;
    while filled < length {
        match rustix::rand::getrandom(&mut data[filled..], rustix::rand::GetRandomFlags::empty()) {
            Ok(count) => filled += count,
            Err(_) => return throw(scope, "no random bytes are available"),
        }
    }
    if let Some(array) = uint8_array(scope, data) {
        rv.set(array.into());
    }
}

fn digest(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let algorithm = text(scope, args.get(0));
    let data = match bytes(args.get(1)) {
        Ok(data) => data.unwrap_or_default(),
        Err(message) => return throw(scope, message),
    };
    let output = match algorithm.as_str() {
        "SHA-256" => Sha256::digest(&data).to_vec(),
        "SHA-384" => Sha384::digest(&data).to_vec(),
        "SHA-512" => Sha512::digest(&data).to_vec(),
        _ => return throw(scope, "digest supports SHA-256, SHA-384, and SHA-512"),
    };
    if let Some(array) = uint8_array(scope, output) {
        rv.set(array.into());
    }
}

// Parses a URL as the WHATWG URL standard does, or sets one component of a
// parsed URL, and returns its components as JSON.
fn url(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let href = text(scope, args.get(0));
    let base = args.get(1);
    let base = (!base.is_null_or_undefined()).then(|| text(scope, base));
    let component = args.get(2);
    let component = (!component.is_null_or_undefined()).then(|| text(scope, component));
    let value = text(scope, args.get(3));
    let parsed = match &base {
        Some(base) => url::Url::parse(base).and_then(|base| base.join(&href)),
        None => url::Url::parse(&href),
    };
    let Ok(mut parsed) = parsed else {
        return throw(scope, &format!("{href} is not a valid URL"));
    };
    if let Some(component) = component {
        // The setters ignore values the standard ignores, as browsers do.
        let _ = match component.as_str() {
            "protocol" => url::quirks::set_protocol(&mut parsed, &value),
            "username" => url::quirks::set_username(&mut parsed, &value),
            "password" => url::quirks::set_password(&mut parsed, &value),
            "host" => url::quirks::set_host(&mut parsed, &value),
            "hostname" => url::quirks::set_hostname(&mut parsed, &value),
            "port" => url::quirks::set_port(&mut parsed, &value),
            "pathname" => {
                url::quirks::set_pathname(&mut parsed, &value);
                Ok(())
            }
            "search" => {
                url::quirks::set_search(&mut parsed, &value);
                Ok(())
            }
            "hash" => {
                url::quirks::set_hash(&mut parsed, &value);
                Ok(())
            }
            _ => return throw(scope, "unknown URL component"),
        };
    }
    let parts = UrlParts {
        href: url::quirks::href(&parsed).to_owned(),
        origin: url::quirks::origin(&parsed),
        protocol: url::quirks::protocol(&parsed).to_owned(),
        username: url::quirks::username(&parsed).to_owned(),
        password: url::quirks::password(&parsed).to_owned(),
        host: url::quirks::host(&parsed).to_owned(),
        hostname: url::quirks::hostname(&parsed).to_owned(),
        port: url::quirks::port(&parsed).to_owned(),
        pathname: url::quirks::pathname(&parsed).to_owned(),
        search: url::quirks::search(&parsed).to_owned(),
        hash: url::quirks::hash(&parsed).to_owned(),
    };
    let Ok(json) = serde_json::to_string(&parts) else {
        return;
    };
    if let Some(value) = v8::String::new(scope, &json) {
        rv.set(value.into());
    }
}
