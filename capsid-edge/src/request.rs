use std::{future, net::IpAddr, sync::Arc, time::Instant};

use capsid_client::Attachment;
use capsid_core::{
    Category,
    units::{KIB, MIB, bytes_usize},
};
use capsid_host::net::{self, Framed, body, hop};
use capsid_model::{
    RouteId,
    access::Principal,
    edge::{Access, Destination, Table, TableRoute, passes::ENTER_PATH},
    private_network::{CALLER_HEADER, normalize_path},
    script::SCRIPT_HEADER,
    time::UnixMillis,
};
use http_body_util::BodyExt as _;
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode, Uri, Version,
    body::{Body as _, Incoming},
    client::conn::http1,
    header::{self, HeaderName, HeaderValue},
    http::uri,
};
use hyper_util::rt::TokioIo;
use tokio::io;
use tokio_util::sync::CancellationToken;

use crate::{
    admission::{Admission, Admitted, Lease},
    api,
    body::{Download, ResponseBody, Upload},
    callers::Callers,
    clock::Clock,
    durable,
    function::{self, Called},
    links::{self, Grant},
    memory::Memory,
    meter::{self, Meter},
    people::{self, Origin},
    refusal::Refusal,
    screens,
    upstream::Upstream,
};

pub(crate) const MAX_HEADER_BYTES: usize = bytes_usize(32 * KIB);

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
        Some(route) => meter::timed(response, &context.upstream, route, started),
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

// What `path` has after the path of the route and a slash.
pub(crate) fn below<'a>(route_path: &str, path: &'a str) -> Option<&'a str> {
    path.strip_prefix(route_path.trim_end_matches('/'))?
        .strip_prefix('/')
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
    let path = normalize_path(request.uri().path()).map_err(Refusal::invalid)?;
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
    let upstream = context.upstream.as_ref();
    let is_screen = matches!(route.to, Destination::Screens { .. });
    if is_screen && let Some(link) = links::find(request.uri()) {
        let Some(grant) = Grant::by_link(upstream, route, link, now) else {
            return if people::browses(&request) {
                Ok(people::ended_link())
            } else {
                Err(Refusal::Link)
            };
        };
        if route.spent {
            return Err(Refusal::Spent);
        }
        return screens::answer(context, route, &path, request, grant).await;
    }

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

    if is_screen {
        return screens::answer(context, route, &path, request, Grant::by_caller(upstream)).await;
    }

    let switch = hop::Switch::take(&mut request);
    // Requests inside such a connection would reach the replica past the routes
    // and their keys.
    if switch
        .as_ref()
        .is_some_and(|switch| speaks_http(switch.protocol()))
    {
        return Err(Refusal::Invalid);
    }

    let (stream, lease) = enter(context, route, &path, request.headers(), &clock).await?;
    clock.touch();
    let (mut parts, incoming) = request.into_parts();
    let query = parts.uri.query().map(|query| format!("?{query}"));
    parts.uri = format!("{path}{}", query.unwrap_or_default())
        .parse::<Uri>()
        .map_err(Refusal::invalid)?;
    parts.version = Version::HTTP_11;
    let caller = caller.as_ref().map(|caller| caller.header.as_str());
    prepare(&mut parts.headers, &host, client, caller)?;
    if let Destination::Replicas {
        script: Some(script),
        ..
    } = &route.to
    {
        let script = HeaderValue::from_str(script.as_str()).map_err(Refusal::invalid)?;
        parts.headers.insert(SCRIPT_HEADER, script);
    }

    let meter = Meter::start(&context.upstream, route.id);
    let upload = Upload::new(incoming, most, clock.clone(), meter.clone());
    let request = Request::from_parts(parts, upload);
    let replica = Replica {
        stream,
        lease,
        clock,
        meter,
    };
    let response = replica.send(request, switch, future::pending()).await?;
    // The owner's host doesn't hold the shard: it lost it since the worker
    // checked, or hasn't learned it has it. The body is gone, so the client
    // tries again.
    if matches!(route.to, Destination::Durable { .. })
        && response.status() == StatusCode::MISDIRECTED_REQUEST
    {
        return Err(Refusal::Moving);
    }
    Ok(response)
}

// Connects to what takes the requests of the route: a replica with a free slot,
// or the owner of a durable's shard, which has no slots.
async fn enter(
    context: &Context,
    route: &TableRoute,
    path: &str,
    headers: &HeaderMap,
    clock: &Clock,
) -> Result<(Attachment, Option<Lease>), Refusal> {
    let upstream = context.upstream.as_ref();
    let deadline = clock.deadline();
    if let Destination::Durable { key, .. } = &route.to {
        let key = durable::key(key, &route.path, path, headers)?;
        let stream = durable::enter(upstream, &context.admission, route, &key, deadline).await?;
        return Ok((stream, None));
    }

    let sticky = route
        .sticky_header
        .as_ref()
        .and_then(|name| headers.get(name))
        .map(HeaderValue::as_bytes);
    let Admitted { stream, lease } = context
        .admission
        .enter(upstream, route, None, sticky, deadline)
        .await?;
    Ok((stream, Some(lease)))
}

// The connection to a replica for one request.
pub(crate) struct Replica {
    pub stream: Attachment,

    pub lease: Option<Lease>,

    pub clock: Clock,

    pub meter: Meter,
}

impl Replica {
    // A connection that the request upgrades is cut once `ended` returns.
    pub(crate) async fn send(
        self,
        request: Request<Upload>,
        switch: Option<hop::Switch>,
        ended: impl Future<Output = ()> + Send + 'static,
    ) -> Result<Response<ResponseBody>, Refusal> {
        let Self {
            stream,
            lease,
            clock,
            meter,
        } = self;
        let (reader, writer) = io::split(stream);
        let (mut sender, connection) = http1::Builder::new()
            .max_buf_size(MAX_HEADER_BYTES)
            .handshake(TokioIo::new(Framed::new(reader, writer)))
            .await
            .map_err(Refusal::failed)?;
        // This task holds the slot. It ends with the connection, when both sides
        // are silent for too long, or when the client leaves, even one that only
        // stopped reading.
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

        let (response, switched) = hop::forward_upgrade(request, switch, &mut sender)
            .await
            .map_err(|error| failed(&error, &clock))?;
        clock.touch();
        let Some(switched) = switched else {
            return Ok(response
                .map(|incoming| Download::new(incoming, clock, meter, replica).boxed_unsync()));
        };
        tokio::spawn(async move {
            let _held = (lease, replica);
            if let Ok((client, mut replica)) = switched.streams().await {
                let mut client = meter.watch(client);
                // Either side may close it at any time.
                tokio::select! {
                    _ = net::relay(&mut client, &mut replica) => {}
                    () = ended => {}
                }
            }
        });
        Ok(response.map(|_| body::empty()))
    }
}

fn failed(error: &capsid_host::Error, clock: &Clock) -> Refusal {
    if clock.expired() {
        Refusal::TimedOut
    } else if error.category() == Category::InvalidInput {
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
        .map(|value| value.to_str().map_err(Refusal::invalid));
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
    hop::strip(headers).map_err(Refusal::invalid)?;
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

    let value = |text: &str| HeaderValue::from_str(text).map_err(Refusal::invalid);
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
