use std::time::Duration;

use capsid_core::{ErrorReport as _, units::DAY_MS};
use capsid_model::script::SCRIPT_HEADER;
use capsid_protocol::{
    ContentDigest,
    guest::{HANGUP_HEADER, PATH_PREFIX},
};
use reqwest::StatusCode;
use rustix::rand::{self, GetRandomFlags};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256, Sha384, Sha512};
use tokio::{sync::mpsc, task, time};
use url::quirks;

use crate::{
    body::{Body, Reader},
    conversion::{to_u16, to_usize},
    executor::{
        body_ops::{self, Argument, until},
        clients::Client,
        durable_ops,
        failure::{FetchError, NotBytes},
        state::{Completion, MAX_TIMERS, Settled, Signal, Sleeping, State, Wake},
    },
    guest,
    invocation::HttpResponse,
};

// The longest single timer.
const MAX_SLEEP_MS: i64 = DAY_MS.cast_signed();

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
#[serde(deny_unknown_fields)]
pub(crate) struct Outbound {
    pub(crate) method: String,

    pub(crate) url: String,

    pub(crate) headers: Vec<(String, String)>,

    #[serde(default)]
    redirect: String,
}

impl Outbound {
    fn follows(&self) -> bool {
        self.redirect == "follow"
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Inbound {
    status: u16,

    status_text: String,

    headers: Vec<(String, String)>,

    url: String,

    redirected: bool,
}

impl Inbound {
    // The fields of a response from an object, as the runtime layer reads
    // them.
    pub(crate) fn of(response: &HttpResponse, url: String) -> Result<String, FetchError> {
        let status = StatusCode::from_u16(response.status).unwrap_or(StatusCode::OK);
        Ok(serde_json::to_string(&Self {
            status: response.status,
            status_text: status.canonical_reason().unwrap_or_default().to_owned(),
            headers: response.headers.clone(),
            url,
            redirected: false,
        })?)
    }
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
    set(scope, ops, "bucket", bucket)?;
    set(scope, ops, "guest", guest_api)?;
    set(scope, ops, "sleep", sleep)?;
    set(scope, ops, "wake", wake)?;
    set(scope, ops, "encode", encode)?;
    set(scope, ops, "decode", decode)?;
    set(scope, ops, "random", random)?;
    set(scope, ops, "digest", digest)?;
    set(scope, ops, "url", url)?;
    body_ops::install(scope, ops)?;
    durable_ops::install(scope, ops)?;
    Some(ops)
}

pub(crate) fn set(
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

pub(crate) fn throw(scope: &v8::PinScope<'_, '_>, message: &str) {
    if let Some(message) = v8::String::new(scope, message) {
        let error = v8::Exception::type_error(scope, message);
        scope.throw_exception(error);
    }
}

pub(crate) fn text(scope: &v8::PinScope<'_, '_>, value: v8::Local<v8::Value>) -> String {
    value.to_rust_string_lossy(scope)
}

// The argument at `index` as a number that the runtime layer gave: the ID of
// an invocation, a request, a body, or a timer.
pub(crate) fn number(
    scope: &v8::PinScope<'_, '_>,
    args: &v8::FunctionCallbackArguments,
    index: i32,
) -> u32 {
    args.get(index).uint32_value(scope).unwrap_or_default()
}

// The bytes of a view argument, or none for null and undefined.
pub(crate) fn bytes(value: v8::Local<v8::Value>) -> Result<Option<Vec<u8>>, NotBytes> {
    if value.is_null_or_undefined() {
        return Ok(None);
    }

    // no-slop-allow: no-discarded-error -- the failed cast only names the V8 type it expected
    let view = v8::Local::<v8::ArrayBufferView>::try_from(value).map_err(|_| NotBytes)?;
    let mut data = vec![0; view.byte_length()];
    view.copy_contents(&mut data);
    Ok(Some(data))
}

pub(crate) fn uint8_array<'s>(
    scope: &v8::PinScope<'s, '_>,
    data: Vec<u8>,
) -> Option<v8::Local<'s, v8::Uint8Array>> {
    let length = data.len();
    let store = v8::ArrayBuffer::new_backing_store_from_vec(data).make_shared();
    let buffer = v8::ArrayBuffer::with_backing_store(scope, &store);
    v8::Uint8Array::new(scope, buffer, 0, length)
}

// The invocation whose code is running: the runtime sets it before each event
// and promise continuations carry it.
pub(crate) fn current(scope: &v8::PinScope<'_, '_>) -> Option<u32> {
    let marker = scope.get_continuation_preserved_embedder_data();
    marker
        .is_uint32()
        .then(|| marker.uint32_value(scope))
        .flatten()
}

pub(crate) fn state<'a>(scope: &'a mut v8::PinScope<'_, '_>) -> Option<&'a mut State> {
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

// `respond(id, status, headers, body)` answers an invocation with bytes, with
// the number of an outlet, or with nothing: `false` says that the body was
// left out, as for a HEAD request, so its headers may give its length.
fn respond(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _: v8::ReturnValue) {
    let id = number(scope, &args, 0);
    let status = args
        .get(1)
        .uint32_value(scope)
        .and_then(|status| to_u16(status, "response status").ok())
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR.as_u16());
    let headers = text(scope, args.get(2));
    let Ok(headers) = serde_json::from_str::<Vec<(String, String)>>(&headers) else {
        return throw(scope, "invalid response headers");
    };
    let (body, outlet) = if args.get(3).is_false() {
        (Body::stream(Reader::ended()), None)
    } else {
        match body_ops::body_argument(scope, args.get(3)) {
            Ok(Some(Argument::Outlet { number, reader })) => {
                (Body::stream(reader.with_length(&headers)), Some(number))
            }
            Ok(Some(Argument::Bytes(bytes))) => (Body::Whole(bytes), None),
            Ok(None) => (Body::default(), None),
            Err(error) => return throw(scope, &error.report().to_string()),
        }
    };
    if let Some(state) = state(scope) {
        state.signals.push(Signal::Respond {
            id,
            response: HttpResponse {
                status,
                headers,
                body,
            },
            outlet,
        });
    }
}

fn fail(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _: v8::ReturnValue) {
    let id = number(scope, &args, 0);
    let error = text(scope, args.get(1));
    if let Some(state) = state(scope) {
        state.signals.push(Signal::Fail { id, error });
    }
}

fn done(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _: v8::ReturnValue) {
    let id = number(scope, &args, 0);
    if let Some(state) = state(scope) {
        state.signals.push(Signal::Done { id });
    }
}

// Registers a promise that an async op settles later, on the event loop.
pub(crate) fn pending<'s>(
    scope: &mut v8::PinScope<'s, '_>,
) -> Option<(v8::Local<'s, v8::Promise>, Reporter)> {
    let resolver = v8::PromiseResolver::new(scope)?;
    let promise = resolver.get_promise(scope);
    let global = v8::Global::new(scope, resolver);
    let invocation = current(scope);
    let state = state(scope)?;
    let id = state.issue_id();
    state.promises.insert(id, global);
    Some((
        promise,
        Reporter {
            version: state.version.clone(),
            promise: id,
            invocation,
            wakes: state.wakes.clone(),
        },
    ))
}

// What a spawned op needs to settle its promise.
pub(crate) struct Reporter {
    version: ContentDigest,

    promise: u32,

    invocation: Option<u32>,

    wakes: mpsc::UnboundedSender<Wake>,
}

impl Reporter {
    pub(crate) fn complete(self, result: Result<Settled, FetchError>) {
        let _ = self.wakes.send(Wake::Settled(Completion {
            version: self.version,
            promise: self.promise,
            invocation: self.invocation,
            result,
        }));
    }
}

// `sleep(timer, milliseconds)` settles when the time passed, unless
// `wake(timer)` ends it before.
fn sleep(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let timer = number(scope, &args, 0);
    let milliseconds = args
        .get(1)
        .integer_value(scope)
        .unwrap_or_default()
        .clamp(0, MAX_SLEEP_MS);
    let full = state(scope).is_some_and(|state| state.timers.len() >= MAX_TIMERS);
    if full {
        return throw(scope, "too many timers are pending");
    }

    let Some((promise, reporter)) = pending(scope) else {
        return;
    };
    let sleeping = Sleeping {
        promise: reporter.promise,
        task: task::spawn_local(async move {
            time::sleep(Duration::from_millis(milliseconds.unsigned_abs())).await;
            reporter.complete(Ok(Settled::Slept { timer }));
        })
        .abort_handle(),
    };
    if let Some(state) = state(scope) {
        state.timers.insert(timer, sleeping);
    }

    rv.set(promise.into());
}

// `wake(timer)` drops a timer's sleep, whose promise then never settles.
fn wake(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, _: v8::ReturnValue) {
    let timer = number(scope, &args, 0);
    if let Some(state) = state(scope)
        && let Some(sleeping) = state.timers.remove(&timer)
    {
        sleeping.task.abort();
        state.promises.remove(&sleeping.promise);
    }
}

// `fetch(number, request, body)` sends request `number` and settles when the
// head of its response arrives, with the head and either the body's bytes or
// true, for a body to read by the request's number.
fn fetch(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let number = number(scope, &args, 0);
    let meta = text(scope, args.get(1));
    let Ok(outbound) = serde_json::from_str::<Outbound>(&meta) else {
        return throw(scope, "invalid fetch request");
    };
    let body = match body_ops::body_argument(scope, args.get(2)) {
        Ok(body) => body,
        Err(error) => return throw(scope, &error.report().to_string()),
    };
    let Some(state) = state(scope) else {
        return;
    };
    let client = state.clients.client(outbound.follows());
    if let Some(promise) = send(scope, number, client, outbound, body) {
        rv.set(promise.into());
    }
}

// A request to a bucket the version binds in `env`, through the guest API,
// which the gateway checks against the buckets the script binds.
// `url` is the path under the bucket, such as `/objects?key=a`; the other
// arguments are those of `fetch`.
fn bucket(scope: &mut v8::PinScope, args: v8::FunctionCallbackArguments, mut rv: v8::ReturnValue) {
    let binding = text(scope, args.get(0));
    let number = number(scope, &args, 1);
    let meta = text(scope, args.get(2));
    let Ok(mut outbound) = serde_json::from_str::<Outbound>(&meta) else {
        return throw(scope, "invalid bucket request");
    };
    let body = match body_ops::body_argument(scope, args.get(3)) {
        Ok(body) => body,
        Err(error) => return throw(scope, &error.report().to_string()),
    };
    let Some(state) = state(scope) else {
        return;
    };
    let Some(name) = state.buckets.get(&binding) else {
        return throw(scope, &format!("env binds no bucket {binding}"));
    };
    // The parsed path is checked, since parsing resolves `..` and `%2e%2e`
    // segments that would leave the bucket.
    let under = format!("{PATH_PREFIX}/buckets/{name}/");
    let url = format!(
        "http://{}{PATH_PREFIX}/buckets/{name}{}",
        state.clients.api.address, outbound.url
    );
    let inside = outbound.url.starts_with('/')
        && reqwest::Url::parse(&url).is_ok_and(|parsed| parsed.path().starts_with(&under));
    if !inside {
        return throw(
            scope,
            &format!("{} is not a path under a bucket", outbound.url),
        );
    }

    outbound.url = url;
    signed(&mut outbound, &state.script);
    let client = state.clients.guest();
    if let Some(promise) = send(scope, number, client, outbound, body) {
        rv.set(promise.into());
    }
}

// The guest API's paths a script reaches through `env`: the project API, its
// sandboxes, and the functions, KMS keys, certificate authorities, and
// ledgers it binds. The gateway checks each against the script that
// `SCRIPT_HEADER` names.
const GUEST_PATHS: [&str; 6] = [
    "/api/",
    "/children",
    "/functions/",
    "/kms/",
    "/ca/",
    "/ledgers/",
];

// A request through the guest API on behalf of the calling script; `url` is
// the path under `/v1`, such as `/api/projects`, and the arguments are those
// of `fetch`.
fn guest_api(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue,
) {
    let number = number(scope, &args, 0);
    let meta = text(scope, args.get(1));
    let Ok(mut outbound) = serde_json::from_str::<Outbound>(&meta) else {
        return throw(scope, "invalid guest API request");
    };
    let body = match body_ops::body_argument(scope, args.get(2)) {
        Ok(body) => body,
        Err(error) => return throw(scope, &error.report().to_string()),
    };
    let Some(state) = state(scope) else {
        return;
    };
    // The parsed path is checked, since parsing resolves `..` segments.
    let url = format!(
        "http://{}{PATH_PREFIX}{}",
        state.clients.api.address, outbound.url
    );
    let allowed = outbound.url.starts_with('/')
        && reqwest::Url::parse(&url).is_ok_and(|parsed| {
            GUEST_PATHS
                .iter()
                .any(|path| parsed.path().starts_with(&format!("{PATH_PREFIX}{path}")))
        });
    if !allowed {
        return throw(
            scope,
            &format!("{} is not a path a script may call", outbound.url),
        );
    }

    outbound.url = url;
    signed(&mut outbound, &state.script);
    let client = state.clients.guest();
    if let Some(promise) = send(scope, number, client, outbound, body) {
        rv.set(promise.into());
    }
}

// Names the calling script on a request to the gateway, in place of any
// header of that name the script set, and has the request end when the script
// cancels it.
fn signed(outbound: &mut Outbound, script: &str) {
    outbound
        .headers
        .retain(|(name, _)| !name.eq_ignore_ascii_case(SCRIPT_HEADER));
    outbound
        .headers
        .push((SCRIPT_HEADER.to_owned(), script.to_owned()));
    outbound
        .headers
        .push((HANGUP_HEADER.to_owned(), "1".to_owned()));
}

// Sends a subrequest of the current invocation once the durable output gate
// opens. The count is checked before the request leaves, so a script past its
// limit sends nothing.
fn send<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    number: u32,
    client: Client,
    outbound: Outbound,
    body: Option<Argument>,
) -> Option<v8::Local<'s, v8::Promise>> {
    let invocation = current(scope);
    let state = state(scope)?;
    if let Err(error) = state.count_subrequest(invocation) {
        throw(scope, &error.report().to_string());
        return None;
    }

    let cancelled = state.cancelled(number);
    let body = body.map(|body| body.body(&outbound.headers));
    let gate = durable_ops::gate(scope);
    let (promise, reporter) = pending(scope)?;
    task::spawn_local(async move {
        let sent = async {
            durable_ops::opened(gate).await?;
            let (meta, body) = perform(client, outbound, body).await?;
            Ok(Settled::Fetched { number, meta, body })
        };
        reporter.complete(until(cancelled, sent).await);
    });
    Some(promise)
}

async fn perform(
    client: Client,
    outbound: Outbound,
    body: Option<Body>,
) -> Result<(String, Body), FetchError> {
    let Ok(method) = reqwest::Method::from_bytes(outbound.method.as_bytes()) else {
        return Err(FetchError::Method(outbound.method));
    };
    let url = reqwest::Url::parse(&outbound.url).map_err(|source| FetchError::Url {
        url: outbound.url.clone(),
        source,
    })?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(FetchError::Scheme(url.scheme().to_owned()));
    }

    let Client { http, places } = client;
    let place = match places {
        Some(places) => guest::place(places).await,
        None => None,
    };
    let streamed = matches!(body, Some(Body::Stream(_)));
    let mut request = http.request(method, url.clone());
    for (name, value) in &outbound.headers {
        // Only a script knows how long the body is that it streams.
        let length = streamed && name == "content-length";
        if length || !SKIPPED_HEADERS.contains(&name.as_str()) {
            request = request.header(name.as_str(), value.as_str());
        }
    }

    request = match body {
        Some(Body::Whole(bytes)) => request.body(bytes),
        Some(Body::Stream(stream)) => request.body(reqwest::Body::wrap(stream)),
        None => request,
    };
    let response = request.send().await.map_err(FetchError::Send)?;
    let status = response.status();
    // The client returns a redirect that it can't follow, as these repeat
    // the body.
    if streamed
        && outbound.follows()
        && matches!(
            status,
            StatusCode::TEMPORARY_REDIRECT | StatusCode::PERMANENT_REDIRECT
        )
    {
        return Err(FetchError::Redirect(status));
    }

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
    let meta = serde_json::to_string(&inbound)?;
    Ok((meta, Body::fetched(response).holding(place)))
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
        Err(error) => return throw(scope, &error.report().to_string()),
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
    let length = number(scope, &args, 0);
    let Some(length) = to_usize(length, "random length")
        .ok()
        .filter(|length| *length <= MAX_RANDOM_BYTES)
    else {
        return throw(scope, "too many random bytes");
    };

    let mut data = vec![0; length];
    let mut filled = 0;
    while filled < length {
        match rand::getrandom(&mut data[filled..], GetRandomFlags::empty()) {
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
        Err(error) => return throw(scope, &error.report().to_string()),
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
            "protocol" => quirks::set_protocol(&mut parsed, &value),
            "username" => quirks::set_username(&mut parsed, &value),
            "password" => quirks::set_password(&mut parsed, &value),
            "host" => quirks::set_host(&mut parsed, &value),
            "hostname" => quirks::set_hostname(&mut parsed, &value),
            "port" => quirks::set_port(&mut parsed, &value),
            "pathname" => {
                quirks::set_pathname(&mut parsed, &value);
                Ok(())
            }
            "search" => {
                quirks::set_search(&mut parsed, &value);
                Ok(())
            }
            "hash" => {
                quirks::set_hash(&mut parsed, &value);
                Ok(())
            }
            _ => return throw(scope, "unknown URL component"),
        };
    }

    let parts = UrlParts {
        href: quirks::href(&parsed).to_owned(),
        origin: quirks::origin(&parsed),
        protocol: quirks::protocol(&parsed).to_owned(),
        username: quirks::username(&parsed).to_owned(),
        password: quirks::password(&parsed).to_owned(),
        host: quirks::host(&parsed).to_owned(),
        hostname: quirks::hostname(&parsed).to_owned(),
        port: quirks::port(&parsed).to_owned(),
        pathname: quirks::pathname(&parsed).to_owned(),
        search: quirks::search(&parsed).to_owned(),
        hash: quirks::hash(&parsed).to_owned(),
    };
    let Ok(json) = serde_json::to_string(&parts) else {
        return;
    };
    if let Some(value) = v8::String::new(scope, &json) {
        rv.set(value.into());
    }
}
