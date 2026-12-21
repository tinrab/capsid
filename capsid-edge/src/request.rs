use std::{net::IpAddr, sync::Arc, time::Instant};

use capsid_core::units::MIB;
use capsid_host::net::{self, Framed, hop};
use capsid_model::{
    RouteId,
    access::Principal,
    edge::{Access, Destination, Table, passes::ENTER_PATH},
    private_network::{CALLER_HEADER, normalize_path},
    script::SCRIPT_HEADER,
    time::UnixMillis,
};
use http_body_util::{BodyExt as _, Empty};
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode, Uri, Version,
    body::{Body as _, Incoming},
    client::conn::http1,
    header::{self, HeaderName, HeaderValue},
    http::uri,
    upgrade::{self, OnUpgrade},
};
use hyper_util::rt::TokioIo;
use tokio::io;
use tokio_util::sync::CancellationToken;

use crate::{
    admission::{Admission, Admitted},
    api,
    body::{Download, ResponseBody, Upload},
    callers::Callers,
    clock::Clock,
    durable,
    function::{self, Called},
    memory::Memory,
    meter::{Meter, Timed},
    people::{self, Origin},
    refusal::Refusal,
    upstream::Upstream,
};

pub(crate) const MAX_HEADER_BYTES: usize = 32 * 1024;

// Headers that only Capsid writes.
const RESERVED_PREFIX: &str = "capsid-";

// Headers that pick a script or a durable on a script host, which only Capsid
// writes too.
const HOST_PREFIX: &str = "x-capsid-";

const FORWARDED_FOR: HeaderName = HeaderName::from_static("x-forwarded-for");

const FORWARDED_PROTO: HeaderName = HeaderName::from_static("x-forwarded-proto");

const FORWARDED_HOST: HeaderName = HeaderName::from_static("x-forwarded-host");

const FORWARDED: HeaderName = HeaderName::from_static("forwarded");

pub(crate) struct Context {
    pub upstream: Arc<dyn Upstream>,
    pub admission: Admission,
    pub callers: Callers,
    pub memory: Memory,
}

#[derive(Clone, Copy)]
pub(crate) struct Client {
    pub address: IpAddr,
    pub tls: bool,
    // Through a load balancer, whose headers about the client count.
    pub fronted: bool,
}

pub(crate) async fn answer(
    context: Arc<Context>,
    client: Client,
    request: Request<Incoming>,
) -> Response<ResponseBody> {
    let one_at_a_time = request.version() != Version::HTTP_2;
    let started = Instant::now();
    let mut found = None;
    let response = match handle(&context, client, request, &mut found).await {
        Ok(response) => response,
        Err(refusal) => {
            let mut response = refusal.response();
            // The client may see the end of its request elsewhere, so nothing
            // that follows on the connection can be trusted.
            if refusal == Refusal::Invalid && one_at_a_time {
                let close = HeaderValue::from_static("close");
                response.headers_mut().insert(header::CONNECTION, close);
            }
            response
        }
    };
    match found {
        Some(route) => Timed::wrap(response, &context.upstream, route, started),
        None => response,
    }
}

fn speaks_http(protocol: &HeaderValue) -> bool {
    protocol.to_str().map_or(true, |protocols| {
        protocols.split(',').any(|protocol| {
            let protocol = protocol.trim().to_ascii_lowercase();
            protocol.starts_with("h2")
                || protocol.starts_with("http")
                || protocol.starts_with("tls")
        })
    })
}

async fn handle(
    context: &Context,
    client: Client,
    mut request: Request<Incoming>,
    found: &mut Option<RouteId>,
) -> Result<Response<ResponseBody>, Refusal> {
    if request.method() == Method::CONNECT
        || !matches!(request.version(), Version::HTTP_11 | Version::HTTP_2)
    {
        return Err(Refusal::Invalid);
    }

    let authority = authority(&request)?.to_owned();
    let host = host(&authority)?;
    let origin = Origin {
        secure: client.tls || client.fronted,
        authority: &authority,
    };
    let path = normalize_path(request.uri().path()).map_err(|_| Refusal::Invalid)?;
    let table: Arc<Table> = Arc::clone(&context.upstream.table().borrow());
    let pass = people::take_pass(request.headers_mut(), origin);
    if path == ENTER_PATH && table.admits_people(&host) {
        return people::enter(context.upstream.as_ref(), &host, origin, &request).await;
    }

    let route = table.find(&host, &path).ok_or(Refusal::NoRoute)?;
    *found = Some(route.id);
    if route.to == Destination::Api {
        return api::answer(context, client, &host, origin.url(), request).await;
    }

    let now = UnixMillis::now();
    let admitted = context
        .callers
        .admit(&table, route, request.headers_mut(), now);
    let caller = match admitted {
        Err(Refusal::Unauthorized) if route.access == Access::People => {
            let person = pass.and_then(|pass| people::caller(&table, route, &pass, now));
            if person.is_some() {
                people::check_origin(&request, origin)?;
            } else if people::browses(&request) {
                return Ok(people::sign_in(&table, &request, origin));
            } else {
                return Err(Refusal::Unauthorized);
            }
            person
        }
        admitted => admitted?,
    };

    if route.spent {
        return Err(Refusal::Spent);
    }

    let most = u64::from(route.limits.body_mib) * MIB;
    if request.body().size_hint().lower() > most {
        return Err(Refusal::TooLarge);
    }

    let clock = Clock::start(route.limits.idle_timeout(), route.limits.request_timeout());
    if let Destination::Function { function } = route.to {
        let anyone = || Principal::Route { id: route.id };
        let called = Called {
            route,
            function,
            caller: caller.map_or_else(anyone, |caller| caller.principal),
            path: &path,
            clock,
        };
        return function::answer(context, called, request).await;
    }

    let protocol = hop::take_upgrade(request.headers_mut());
    // Requests inside such a connection would reach the replica past the routes
    // and their keys.
    if protocol.as_ref().is_some_and(speaks_http) {
        return Err(Refusal::Invalid);
    }

    let (stream, lease) = if let Destination::Durable { key, .. } = &route.to {
        let key = durable::key(key, &route.path, &path, request.headers())?;
        let upstream = context.upstream.as_ref();
        let deadline = clock.deadline();
        let stream = durable::enter(upstream, &context.admission, route, &key, deadline).await?;
        (stream, None)
    } else {
        let sticky = route
            .sticky_header
            .as_ref()
            .and_then(|name| request.headers().get(name))
            .map(|value| value.as_bytes().to_vec());
        let Admitted { stream, lease } = context
            .admission
            .enter(
                context.upstream.as_ref(),
                route,
                sticky.as_deref(),
                clock.deadline(),
            )
            .await?;
        (stream, Some(lease))
    };
    let upgraded = protocol.is_some().then(|| upgrade::on(&mut request));
    clock.touch();

    let (mut parts, incoming) = request.into_parts();
    let query = parts.uri.query().map(|query| format!("?{query}"));
    parts.uri = format!("{path}{}", query.unwrap_or_default())
        .parse::<Uri>()
        .map_err(|_| Refusal::Invalid)?;
    parts.version = Version::HTTP_11;
    let caller = caller.as_ref().map(|caller| caller.header.as_str());
    prepare(&mut parts.headers, &host, client, caller)?;
    if let Destination::Service {
        script: Some(script),
        ..
    } = &route.to
    {
        let script = HeaderValue::from_str(script.as_str()).map_err(|_| Refusal::Invalid)?;
        parts.headers.insert(SCRIPT_HEADER, script);
    }

    if let Some(protocol) = &protocol {
        announce(&mut parts.headers, protocol);
    }

    let meter = Meter::start(&context.upstream, route.id);
    let upload = Upload::new(incoming, most, clock.clone(), meter.clone());

    let (reader, writer) = io::split(stream);
    let (mut sender, connection) = http1::Builder::new()
        .max_buf_size(MAX_HEADER_BYTES)
        .handshake(TokioIo::new(Framed::new(reader, writer)))
        .await
        .map_err(|_| Refusal::Failed)?;
    // This task holds the slot. It ends with the connection, when both sides are
    // silent for too long, or when the client leaves, even one that only stopped
    // reading.
    let left = CancellationToken::new();
    let replica = left.clone().drop_guard();
    let lease = Arc::new(lease);
    let held = Arc::clone(&lease);
    let ticking = clock.clone();
    tokio::spawn(async move {
        let _held = held;
        tokio::select! {
            _ = connection.with_upgrades() => {}
            () = ticking.run_out() => {}
            () = left.cancelled() => {}
        }
    });

    let mut response = sender
        .send_request(Request::from_parts(parts, upload))
        .await
        .map_err(|error| failed(&error, &clock))?;
    clock.touch();
    // The owner's host doesn't hold the shard: it lost it since the worker
    // checked, or hasn't learned it has it. The body is gone, so the client
    // tries again.
    if matches!(route.to, Destination::Durable { .. })
        && response.status() == StatusCode::MISDIRECTED_REQUEST
    {
        return Err(Refusal::Moving);
    }

    if let Some((client, replica_side)) = switched(&mut response, protocol, upgraded)? {
        tokio::spawn(async move {
            let _held = (lease, replica);
            if let Ok((client, replica)) = tokio::try_join!(client, replica_side) {
                let mut client = meter.watch(TokioIo::new(client));
                // Either side may close it at any time.
                let _ = net::relay(&mut client, &mut TokioIo::new(replica)).await;
            }
        });
        return Ok(response.map(|_| empty()));
    }

    Ok(response.map(|incoming| Download::new(incoming, clock, meter, replica).boxed()))
}

// Readies the response to a request that asked to switch to `protocol`.
// Once the server switched, the response names the protocol it chose, and
// the client's and the server's upgrades come back to be joined.
pub(crate) fn switched(
    response: &mut Response<Incoming>,
    protocol: Option<HeaderValue>,
    client: Option<OnUpgrade>,
) -> Result<Option<(OnUpgrade, OnUpgrade)>, Refusal> {
    if response.status() != StatusCode::SWITCHING_PROTOCOLS {
        // A server may advertise a protocol in an ordinary response.
        hop::take_upgrade(response.headers_mut());
        hop::strip(response.headers_mut()).map_err(|_| Refusal::Failed)?;
        return Ok(None);
    }

    let (Some(mut protocol), Some(client)) = (protocol, client) else {
        return Err(Refusal::Failed);
    };
    if let Some(chosen) = hop::take_upgrade(response.headers_mut()) {
        protocol = chosen;
    }

    let server = upgrade::on(&mut *response);
    hop::strip(response.headers_mut()).map_err(|_| Refusal::Failed)?;
    announce(response.headers_mut(), &protocol);
    Ok(Some((client, server)))
}

pub(crate) fn empty() -> ResponseBody {
    Empty::new().map_err(|never| match never {}).boxed()
}

fn failed(error: &hyper::Error, clock: &Clock) -> Refusal {
    if clock.expired() {
        Refusal::TimedOut
    } else if error.is_user() {
        // The body had no length, and grew past the limit.
        Refusal::TooLarge
    } else {
        Refusal::Failed
    }
}

// The host a request is for, as the client wrote it. A request that names two
// is refused, since a replica could read the other one.
fn authority(request: &Request<Incoming>) -> Result<&str, Refusal> {
    let mut named = request
        .headers()
        .get_all(header::HOST)
        .iter()
        .map(|value| value.to_str().map_err(|_| Refusal::Invalid));
    let header = named.next().transpose()?;
    if named.next().is_some() {
        return Err(Refusal::Invalid);
    }

    let authority = request.uri().authority().map(uri::Authority::as_str);
    match (authority, header) {
        (Some(authority), Some(header)) if !authority.eq_ignore_ascii_case(header) => {
            Err(Refusal::Invalid)
        }
        (Some(host), _) | (None, Some(host)) => Ok(host),
        (None, None) => Err(Refusal::Invalid),
    }
}

// In lowercase and without the port.
fn host(authority: &str) -> Result<String, Refusal> {
    let name = match authority.rsplit_once(':') {
        Some((name, port)) if port.bytes().all(|byte| byte.is_ascii_digit()) => name,
        _ => authority,
    };
    if name.contains('@') {
        return Err(Refusal::Invalid);
    }
    Ok(name.to_ascii_lowercase())
}

fn prepare(
    headers: &mut HeaderMap,
    host: &str,
    client: Client,
    caller: Option<&str>,
) -> Result<(), Refusal> {
    hop::strip(headers).map_err(|_| Refusal::Invalid)?;
    headers.remove(header::EXPECT);
    headers.remove(FORWARDED);
    let reserved: Vec<HeaderName> = headers
        .keys()
        .filter(|name| {
            // Some servers read `capsid_caller` as `capsid-caller`.
            let name = name.as_str().replace('_', "-");
            name.starts_with(RESERVED_PREFIX) || name.starts_with(HOST_PREFIX)
        })
        .cloned()
        .collect();
    for name in reserved {
        headers.remove(name);
    }

    let value = |text: &str| HeaderValue::from_str(text).map_err(|_| Refusal::Invalid);
    headers.insert(header::HOST, value(host)?);
    headers.insert(FORWARDED_HOST, value(host)?);
    let address = client_address(headers, client);
    headers.insert(FORWARDED_FOR, value(&address.to_string())?);
    let secure = client.tls || client.fronted;
    headers.insert(
        FORWARDED_PROTO,
        HeaderValue::from_static(if secure { "https" } else { "http" }),
    );
    if let Some(caller) = caller {
        headers.insert(CALLER_HEADER, value(caller)?);
    }
    Ok(())
}

// Where the client is. A load balancer adds the client at the end of what the
// client sent, which could be anything.
pub(crate) fn client_address(headers: &HeaderMap, client: Client) -> IpAddr {
    headers
        .get_all(FORWARDED_FOR)
        .iter()
        .next_back()
        .filter(|_| client.fronted)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.rsplit(',').next())
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(client.address)
}

// The fields belong to one hop, so each hop writes its own.
pub(crate) fn announce(headers: &mut HeaderMap, protocol: &HeaderValue) {
    headers.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
    headers.insert(header::UPGRADE, protocol.clone());
}
