use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_attachment::Failure;
use capsid_client::{Attachment, Stream};
use capsid_cluster_protocol::WorkerProtocol;
use capsid_core::{Category, sync::lock};
use capsid_durable_storage::{Shards, check_client};
use capsid_error::{Error, Result};
use capsid_guest_gateway::durables::{self, Opening, Owners, Sender};
use capsid_host::{
    StateRoot,
    net::{
        self, Framed, Guarded,
        body::{self, Body},
        hop::{self, Switch},
        read_frame, write_frame,
    },
};
use capsid_membership::load_membership;
use capsid_model::{
    DurableClassId, NodeId,
    cluster::Role,
    durable::{FAILURE_HEADER, ObjectCall, SandboxCall},
    private_network::Endpoint,
    script::CONTROL_PORT,
};
use capsid_protocol::{forwarding, reason};
use capsid_proxy::backend::Backend;
use capsid_worker_journal::WorkerJournal;
use hyper::{
    Request, Response, StatusCode,
    body::Incoming,
    header::{CONTENT_TYPE, HeaderValue},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use tokio::{
    io::{self, AsyncRead, AsyncWrite, ReadHalf, WriteHalf},
    net::UnixStream,
    task,
};
use tokio_rustls::server::TlsStream;

use crate::{
    ingress_server::Ends, peer_streams::PeerStream, private_calls::CallCounter, private_services,
};

// How long the owner's worker may take to answer before the call is tried
// again.
const OWNER_TIMEOUT: Duration = Duration::from_secs(2);

type Reply = Response<Body>;

// What a worker asks another for one request to a durable: the owner of a
// script class's shard, or the sandbox of an image class's key.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Opened {
    Object(ObjectCall),

    Sandbox(SandboxCall),
}

// What the worker of a replica or of a shard's owner answers before the request.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Answer {
    Open,

    // The replica has as many requests as it takes.
    Full,

    // It no longer has an owner of the shard at that generation, its lease ran
    // out, or its routes don't name the caller; the caller waits for newer
    // routes.
    Moved,

    Failed(Failure),
}

impl Answer {
    // What the worker of a durable that `error` kept closed answers.
    pub(crate) fn unopened(error: &Error) -> Self {
        if error.is_busy() || error.category() == Category::Conflict {
            Self::Moved
        } else {
            Self::Failed(Failure::of(error))
        }
    }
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
        let mut stream =
            private_services::connect_peer(&self.root, node, WorkerProtocol::Durable).await?;
        write_frame(&mut stream, call).await?;
        match read_frame(&mut stream).await? {
            Answer::Open => Ok(Box::new(PeerStream::new(
                stream,
                &self.root,
                &self.calls,
                node,
            ))),
            Answer::Failed(failure) => Err(failure.error()),
            Answer::Moved | Answer::Full => Err(match call {
                Opened::Object(call) => Error::conflict(format!(
                    "the worker of the owner of shard {} of durable class {} doesn't take the call at generation {}",
                    call.shard, call.class, call.generation
                )),
                Opened::Sandbox(call) => Error::busy(format!(
                    "worker {node} doesn't take the call to durable {}/{} at generation {}",
                    call.class, call.key, call.generation
                )),
            }),
        }
    }

    fn node(&self) -> Result<NodeId> {
        Ok(load_membership(&self.root, Role::Worker)?.node())
    }
}

impl Owners for ShardOwners {
    fn open(&self, owner: Endpoint, call: ObjectCall) -> Opening<'_> {
        Box::pin(async move {
            let node = self.node()?;
            if owner.node == node {
                return host(&self.root, &self.shards, &self.calls, node, &call).await;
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
                return sandbox(&self.root, &self.shards, node, None, &call).await;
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

// A guest port as the worker opens it carries forwarding frames, as does a
// stream from an edge.
type Framing<S> = Framed<ReadHalf<S>, WriteHalf<S>>;

pub(crate) fn framed<S: AsyncRead + AsyncWrite>(stream: S) -> Framing<S> {
    let (reader, writer) = io::split(stream);
    Framed::new(reader, writer)
}

// Opens the control port of the script host that owns the shard `call`
// names, on this worker, after `Shards` confirms it holds the shard at the
// call's generation and the worker's lease holds. The stream counts as a call on
// the script host's attempt while it is open, so that a drain waits for it.
pub(crate) async fn host(
    root: &StateRoot,
    shards: &Shards,
    calls: &CallCounter,
    node: NodeId,
    call: &ObjectCall,
) -> Result<Attachment> {
    let owner = shards.serving(node, call)?;
    let open = calls.open(owner.attempt);
    let root = root.clone();
    let guest = task::spawn_blocking(move || {
        let backend = Backend {
            node,
            instance: owner.instance,
            attempt: owner.attempt,
            port: CONTROL_PORT,
            attached: false,
            unready: false,
        };
        backend.open(&root, |running| {
            if !running.instance.script_host {
                return Err(Error::denied("the shard's owner is not a script host"));
            }
            Ok(())
        })
    })
    .await??;
    Ok(Box::new(Guarded {
        stream: framed(UnixStream::from_std(guest)?),
        guard: open,
    }))
}

// Opens the class port of the sandbox that holds `call`'s key on this
// worker at the call's generation, in the key's turn, which lasts as long as the
// stream. `from` is the worker that calls, unless it's this one.
async fn sandbox(
    root: &StateRoot,
    shards: &Shards,
    node: NodeId,
    from: Option<NodeId>,
    call: &SandboxCall,
) -> Result<Attachment> {
    let seat = shards
        .seat_of(call.class, &call.key)
        .filter(|seat| seat.generation == call.generation)
        .ok_or_else(|| {
            Error::busy(format!(
                "durable {}/{} does not run on this worker at generation {}",
                call.class, call.key, call.generation
            ))
        })?;
    if let Some(from) = from {
        check_client(from, seat.class, &seat.clients)?;
    }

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
            attached: false,
            unready: false,
        };
        backend.open(&root, |_| Ok(()))
    })
    .await??;
    Ok(Box::new(Guarded {
        stream: framed(UnixStream::from_std(guest)?),
        guard: turn,
    }))
}

// Takes a request for a durable from a script host or a sandbox on another
// worker, while one there binds its class.
pub(crate) async fn incoming<T>(
    root: StateRoot,
    Ends { here, from, .. }: Ends,
    shards: Shards,
    calls: CallCounter,
    mut stream: TlsStream<T>,
) -> Result<()>
where
    T: Stream + 'static,
{
    let opened: Opened = capsid_host::with_deadline(
        forwarding::CONNECT_TIMEOUT,
        "call to a durable",
        read_frame(&mut stream),
    )
    .await??;
    let (held, class, key) = match opened {
        Opened::Object(call) => {
            let held = match shards.check_caller(from, &call) {
                Ok(()) => host(&root, &shards, &calls, here, &call).await,
                Err(error) => Err(error),
            };
            (held, call.class, call.key)
        }
        Opened::Sandbox(call) => {
            let held = sandbox(&root, &shards, here, Some(from), &call).await;
            (held, call.class, call.key)
        }
    };
    let held = match held {
        Ok(held) => held,
        Err(error) => return Ok(write_frame(&mut stream, &Answer::unopened(&error)).await?),
    };
    write_frame(&mut stream, &Answer::Open).await?;
    proxy(stream, held, class, key, Sender::Worker).await
}

fn refused(status: StatusCode, message: &str) -> Reply {
    let mut reply = Response::new(body::full(format!("{message}\n")));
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
    guest: Attachment,
    class: DurableClassId,
    key: String,
    sender: Sender<'static>,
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
                Err(error) => refused(StatusCode::BAD_GATEWAY, &reason::of(&error)),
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
    guest: Attachment,
    (class, key): &(DurableClassId, String),
    sender: Sender<'_>,
    mut request: Request<Incoming>,
) -> Result<Reply> {
    let switch = Switch::take(&mut request);
    let (mut parts, body) = request.into_parts();
    durables::address(&mut parts.headers, *class, key, sender)?;
    let mut host = net::handshake(guest).await?;
    let request = Request::from_parts(parts, body::passed(body));
    let (response, switched) = hop::forward_upgrade(request, switch, &mut host).await?;
    if let Some(switched) = switched {
        tokio::spawn(async move {
            // Either side may close it at any time.
            let _ = switched.relay().await;
        });
    }
    Ok(response.map(body::passed))
}
