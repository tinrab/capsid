use std::{
    convert::Infallible,
    io,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context as TaskContext, Poll},
    time::Duration,
};

use capsid_client::{Attachment, Stream};
use capsid_cluster_protocol::DURABLE_ALPN;
use capsid_core::sync::lock;
use capsid_durable_storage::{Shards, Turn};
use capsid_error::{Error, Result};
use capsid_guest_gateway::durables::{self, Opening, Owners, Sender};
use capsid_host::{
    StateRoot,
    net::{self, Framed, hop, read_frame, write_frame},
};
use capsid_membership::{load_membership, p2p};
use capsid_model::{
    DurableClassId, NodeId,
    cluster::Role,
    durable::{FAILURE_HEADER, ObjectCall, SandboxCall},
    private_network::Endpoint,
    script::CONTROL_PORT,
};
use capsid_protocol::forwarding;
use capsid_proxy::backend::Backend;
use capsid_worker_journal::WorkerJournal;
use http_body_util::{BodyExt as _, Full, combinators::BoxBody};
use hyper::{
    HeaderMap, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    header::{CONNECTION, CONTENT_TYPE, HeaderValue, UPGRADE},
    server::conn::http1,
    service::service_fn,
    upgrade,
};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use tokio::{
    io::{self as tokio_io, AsyncRead, AsyncWrite, ReadBuf, ReadHalf, WriteHalf},
    net::UnixStream,
    task,
};
use tokio_rustls::server;

use crate::{
    private_calls::{CallCounter, OpenCall},
    private_services::RouteTable,
};

// How long the owner's worker may take to answer before the call is tried
// again.
const OWNER_TIMEOUT: Duration = Duration::from_secs(2);

type Reply = Response<BoxBody<Bytes, hyper::Error>>;

// What a worker asks another for one request to a durable: the owner of a
// script class's shard, or the sandbox of an image class's key.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Opened {
    Object(ObjectCall),

    Sandbox(SandboxCall),
}

// What the worker of a shard's owner answers before the request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Answer {
    Open,

    // It no longer has an owner of the shard at that generation, or its lease
    // ran out; the caller waits for newer routes.
    Moved,
}

// The way from this worker's script hosts to the owners of the shards they
// call.
pub(crate) struct ShardOwners {
    root: StateRoot,
    shards: Shards,
    calls: CallCounter,
}

impl ShardOwners {
    pub(crate) fn new(root: StateRoot, shards: Shards, calls: CallCounter) -> Self {
        Self {
            root,
            shards,
            calls,
        }
    }

    async fn remote(&self, node: NodeId, call: &Opened) -> Result<Attachment> {
        let member = load_membership(&self.root, Role::Worker)?;
        let table = RouteTable::require(&self.root)?;
        let ingress = table
            .ingress
            .get(&node)
            .copied()
            .ok_or_else(|| Error::busy("the worker of the durable can't be reached"))?;
        let socket = p2p::connect_data(&self.root, ingress).await?;
        let mut stream = capsid_cluster_protocol::connect_worker(
            &member.cluster,
            member.credentials(),
            node,
            DURABLE_ALPN,
            socket,
        )
        .await?;
        write_frame(&mut stream, call).await?;
        match read_frame(&mut stream).await? {
            Answer::Open => Ok(Box::new(stream)),
            Answer::Moved => Err(match call {
                Opened::Object(call) => Error::conflict(format!(
                    "the worker of the owner of shard {} of durable class {} no longer has it at generation {}",
                    call.shard, call.class, call.generation
                )),
                Opened::Sandbox(call) => Error::busy(format!(
                    "durable {}/{} no longer runs on worker {node} at generation {}",
                    call.class, call.key, call.generation
                )),
            }),
        }
    }

    fn node(&self) -> Result<NodeId> {
        Ok(load_membership(&self.root, Role::Worker)?
            .certificate
            .member
            .node)
    }
}

impl Owners for ShardOwners {
    fn open(&self, owner: Endpoint, call: ObjectCall) -> Opening<'_> {
        Box::pin(async move {
            let node = self.node()?;
            if owner.node == node {
                let (guest, open) =
                    host(&self.root, &self.shards, &self.calls, node, &call).await?;
                let guest = framed(guest);
                return Ok(Box::new(Held {
                    guest,
                    _call: Some(open),
                    _turn: None,
                }) as Attachment);
            }

            capsid_host::with_deadline(
                OWNER_TIMEOUT,
                "connection to a durable's owner",
                self.remote(owner.node, &Opened::Object(call)),
            )
            .await?
        })
    }

    fn open_sandbox(&self, node: NodeId, call: SandboxCall) -> Opening<'_> {
        Box::pin(async move {
            if node == self.node()? {
                let (guest, turn) = sandbox(&self.root, &self.shards, node, &call).await?;
                return Ok(Box::new(Held {
                    guest: framed(guest),
                    _call: None,
                    _turn: Some(turn),
                }) as Attachment);
            }

            // A serial sandbox's turn is taken on its worker, after this.
            capsid_host::with_deadline(
                OWNER_TIMEOUT,
                "connection to a durable's worker",
                self.remote(node, &Opened::Sandbox(call)),
            )
            .await?
        })
    }
}

// A stream to a durable that holds, while it is open, a call on a script
// host's attempt, so that a drain waits for it, or a sandbox's turn, which
// counts as its request.
struct Held {
    guest: Guest,
    _call: Option<OpenCall>,
    _turn: Option<Turn>,
}

impl AsyncRead for Held {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut TaskContext<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.guest).poll_read(context, buffer)
    }
}

impl AsyncWrite for Held {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut TaskContext<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.guest).poll_write(context, buffer)
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.guest).poll_flush(context)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        context: &mut TaskContext<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.guest).poll_shutdown(context)
    }
}

// A guest port as the worker opens it carries forwarding frames, as does a
// stream from an edge.
type Framing<S> = Framed<ReadHalf<S>, WriteHalf<S>>;

type Guest = Framing<UnixStream>;

pub(crate) fn framed<S: AsyncRead + AsyncWrite>(stream: S) -> Framing<S> {
    let (reader, writer) = tokio_io::split(stream);
    Framed::new(reader, writer)
}

// Opens the control port of the script host that owns the shard `call`
// names, on this worker, after `Shards` confirms it holds the shard at the
// call's generation and the worker's lease holds.
pub(crate) async fn host(
    root: &StateRoot,
    shards: &Shards,
    calls: &CallCounter,
    node: NodeId,
    call: &ObjectCall,
) -> Result<(UnixStream, OpenCall)> {
    let owner = shards.serving(node, call)?;
    let open = calls.open(owner.attempt);
    let root = root.clone();
    let guest = task::spawn_blocking(move || {
        let backend = Backend {
            node,
            instance: owner.instance,
            attempt: owner.attempt,
            port: CONTROL_PORT,
        };
        backend.open(&root, |running| {
            if !running.instance.script_host {
                return Err(Error::denied("the shard's owner is not a script host"));
            }
            Ok(())
        })
    })
    .await??;
    Ok((UnixStream::from_std(guest)?, open))
}

// Opens the class port of the sandbox that holds `call`'s key on this
// worker at the call's generation, in the key's turn.
pub(crate) async fn sandbox(
    root: &StateRoot,
    shards: &Shards,
    node: NodeId,
    call: &SandboxCall,
) -> Result<(UnixStream, Turn)> {
    let seat = shards
        .seat_of(call.class, &call.key)
        .filter(|seat| seat.generation == call.generation)
        .ok_or_else(|| {
            Error::busy(format!(
                "durable {}/{} does not run on this worker at generation {}",
                call.class, call.key, call.generation
            ))
        })?;
    let turn = shards.keys().enter(&seat).await?;
    let root = root.clone();
    let guest = task::spawn_blocking(move || {
        let journal = WorkerJournal::open(&root.worker_db())?;
        let attempt = journal.find_execution_instance(seat.instance)?.attempt;
        let backend = Backend {
            node,
            instance: seat.instance,
            attempt,
            port: seat.port,
        };
        backend.open(&root, |_| Ok(()))
    })
    .await??;
    Ok((UnixStream::from_std(guest)?, turn))
}

// Takes a request for a durable from a script host or a sandbox on another
// worker.
pub(crate) async fn incoming<T>(
    root: StateRoot,
    shards: Shards,
    calls: CallCounter,
    mut stream: server::TlsStream<T>,
) -> Result<()>
where
    T: Stream + 'static,
{
    let member = load_membership(&root, Role::Worker)?;
    let certificate = stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|certificates| certificates.first())
        .ok_or_else(|| Error::denied("a call to a durable needs a worker certificate"))?;
    capsid_identity::member_node(member.cluster.id, Role::Worker, certificate.as_ref())?;
    let opened: Opened = capsid_host::with_deadline(
        forwarding::CONNECT_TIMEOUT,
        "call to a durable",
        read_frame(&mut stream),
    )
    .await??;
    let node = member.certificate.member.node;
    match opened {
        Opened::Object(call) => {
            let Ok((guest, _open)) = host(&root, &shards, &calls, node, &call).await else {
                write_frame(&mut stream, &Answer::Moved).await?;
                return Ok(());
            };
            write_frame(&mut stream, &Answer::Open).await?;
            proxy(stream, framed(guest), call.class, call.key, Sender::Cluster).await
        }
        Opened::Sandbox(call) => {
            let Ok((guest, _turn)) = sandbox(&root, &shards, node, &call).await else {
                write_frame(&mut stream, &Answer::Moved).await?;
                return Ok(());
            };
            write_frame(&mut stream, &Answer::Open).await?;
            proxy(stream, framed(guest), call.class, call.key, Sender::Cluster).await
        }
    }
}

fn refused(status: StatusCode, message: &str) -> Reply {
    let body = Full::new(Bytes::from(format!("{message}\n")))
        .map_err(|never| match never {})
        .boxed();
    let mut reply = Response::new(body);
    *reply.status_mut() = status;
    let headers = reply.headers_mut();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    headers.insert(FAILURE_HEADER, HeaderValue::from_static("1"));
    reply
}

// Serves one HTTP/1 request from `stream` by passing it to the object's host
// on `guest`, with the headers that name the object set here. A WebSocket
// upgrade that the object accepts carries the socket both ways until either
// side closes it; such a socket is no request in flight, so a drain doesn't
// wait for it, and the host closes it when it stops.
pub(crate) async fn proxy<S>(
    stream: S,
    guest: Guest,
    class: DurableClassId,
    key: String,
    sender: Sender,
) -> Result<()>
where
    S: Stream + 'static,
{
    let guest = Arc::new(Mutex::new(Some(guest)));
    let call = Arc::new((class, key));
    let service = service_fn(move |request: Request<Incoming>| {
        let (guest, call) = (Arc::clone(&guest), Arc::clone(&call));
        async move {
            let Some(guest) = lock(&guest).take() else {
                return Ok::<_, Infallible>(refused(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "a connection to a durable carries one request",
                ));
            };
            Ok(match forward(guest, &call, sender, request).await {
                Ok(reply) => reply,
                Err(error) => refused(StatusCode::BAD_GATEWAY, &error.to_string()),
            })
        }
    });
    http1::Builder::new()
        .keep_alive(false)
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades()
        .await
        .map_err(|error| Error::busy("a request to a durable failed").with_source(error))
}

async fn forward(
    guest: Guest,
    (class, key): &(DurableClassId, String),
    sender: Sender,
    mut request: Request<Incoming>,
) -> Result<Reply> {
    let protocol = hop::take_upgrade(request.headers_mut());
    let client = protocol.is_some().then(|| upgrade::on(&mut request));
    let (mut parts, body) = request.into_parts();
    durables::address(&mut parts.headers, *class, key, sender)?;
    if let Some(protocol) = &protocol {
        announce(&mut parts.headers, protocol);
    }

    let mut response = durables::send(Box::new(guest), Request::from_parts(parts, body)).await?;
    if response.status() == StatusCode::SWITCHING_PROTOCOLS
        && let (Some(protocol), Some(client)) = (protocol, client)
    {
        let host = upgrade::on(&mut response);
        let chosen = hop::take_upgrade(response.headers_mut()).unwrap_or(protocol);
        hop::strip(response.headers_mut())?;
        announce(response.headers_mut(), &chosen);
        tokio::spawn(async move {
            if let Ok((client, host)) = tokio::try_join!(client, host) {
                // Either side may close it at any time.
                let _ = net::relay(&mut TokioIo::new(client), &mut TokioIo::new(host)).await;
            }
        });
        let (parts, _) = response.into_parts();
        let body = Full::new(Bytes::new())
            .map_err(|never| match never {})
            .boxed();
        return Ok(Response::from_parts(parts, body));
    }

    let (mut parts, body) = response.into_parts();
    hop::take_upgrade(&mut parts.headers);
    hop::strip(&mut parts.headers)?;
    Ok(Response::from_parts(parts, body.boxed()))
}

// The fields belong to one hop, so each hop writes its own.
fn announce(headers: &mut HeaderMap, protocol: &HeaderValue) {
    headers.insert(CONNECTION, HeaderValue::from_static("upgrade"));
    headers.insert(UPGRADE, protocol.clone());
}
