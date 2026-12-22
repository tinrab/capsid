use std::{
    collections::HashSet,
    future,
    net::{IpAddr, SocketAddr, TcpStream},
    os::fd::{AsFd, OwnedFd},
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Extension, Json,
    extract::{ConnectInfo, connect_info::Connected},
    http::{HeaderMap, header},
    response::{IntoResponse, Response},
    serve,
};
use capsid_artifact::ArtifactCache;
use capsid_authority::{Commits, Leadership};
use capsid_client::Stream;
use capsid_cluster::Service;
use capsid_controller::{self as controller, Request};
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, net, secret::Keyring};
use capsid_model::{AttemptId, RuntimeMode, TransferId, api::TRANSFER_HEADER};
use hyper::upgrade;
use hyper_util::rt;
use tokio::{net::UnixListener, sync::Semaphore, time};

use crate::{
    activity, delegations,
    mcp::{Loopback, Mcp},
    metrics, rates, sessions, sign_in,
    tokens::Caller,
    transfers,
};

// The client's socket, or for a connection an edge opened, the client's
// address, which has no socket here, and the origin it reached the edge at.
#[derive(Clone)]
pub(crate) struct PeerSocket {
    socket: Option<Arc<OwnedFd>>,

    client: Option<IpAddr>,

    origin: Option<Arc<str>>,
}

impl PeerSocket {
    pub(crate) fn of(socket: impl AsFd) -> Self {
        Self {
            socket: socket.as_fd().try_clone_to_owned().ok().map(Arc::new),
            client: None,
            origin: None,
        }
    }

    pub(crate) fn edge(client: IpAddr, origin: String) -> Self {
        Self {
            socket: None,
            client: Some(client),
            origin: Some(origin.into()),
        }
    }

    // A connection a sandbox's worker forwarded, whose sandbox has no socket
    // or address here.
    pub(crate) fn forwarded() -> Self {
        Self {
            socket: None,
            client: None,
            origin: None,
        }
    }

    // The peer of the connections that the API opens to itself for a
    // client, such as those of the MCP tools it calls: the same client and
    // origin, with no socket of its own to watch.
    pub(crate) fn loopback(&self) -> Self {
        Self {
            socket: None,
            client: self.address(),
            origin: self.origin.clone(),
        }
    }

    // Where the client reached the API, such as https://capsid.example, when
    // it came through an edge.
    pub(crate) fn origin(&self) -> Option<&str> {
        self.origin.as_deref()
    }

    pub(crate) fn socket(&self) -> Option<Arc<OwnedFd>> {
        self.socket.clone()
    }

    // The address of a TCP peer; a Unix socket's peer has none.
    pub(crate) fn address(&self) -> Option<IpAddr> {
        if let Some(client) = self.client {
            return Some(client);
        }

        let socket = self.socket.as_ref()?.try_clone().ok()?;
        Some(TcpStream::from(socket).peer_addr().ok()?.ip())
    }
}

impl Connected<serve::IncomingStream<'_, UnixListener>> for PeerSocket {
    fn connect_info(stream: serve::IncomingStream<'_, UnixListener>) -> Self {
        Self::of(stream.io())
    }
}

pub(crate) type Connection = Option<Extension<ConnectInfo<PeerSocket>>>;

#[derive(Clone)]
pub(crate) struct ApiState {
    pub(crate) keyring: Keyring,

    pub(crate) cluster: Arc<Service>,

    pub(crate) root: Arc<StateRoot>,

    pub(crate) controller: controller::Channel,

    pub(crate) uploads: Arc<Semaphore>,

    pub(crate) session_permits: Arc<Semaphore>,

    pub(crate) copies: Arc<Semaphore>,

    pub(crate) management_attachments: Arc<Mutex<HashSet<AttemptId>>>,

    pub(crate) mode: RuntimeMode,

    pub(crate) cache: ArtifactCache,

    pub(crate) commits: Arc<Commits>,

    pub(crate) api_listen: Option<SocketAddr>,

    pub(crate) open_sessions: Arc<sessions::Sessions>,

    pub(crate) transfers: Arc<transfers::Transfers>,

    pub(crate) delegations: Arc<delegations::Delegations>,

    pub(crate) rates: Arc<rates::Rates>,

    pub(crate) requests: Arc<metrics::Requests>,

    pub(crate) leadership: Leadership,

    pub(crate) sign_ins: Arc<sign_in::SignIns>,

    pub(crate) mcp: Arc<dyn Mcp>,

    pub(crate) loopback: Arc<Loopback>,

    // Set for each request by its extractor; the router's own copy has none.
    pub(crate) caller: Option<Arc<Caller>>,
}

const RETURN_POLL_INTERVAL: Duration = Duration::from_millis(100);

pub(crate) const OCTET_STREAM: &str = "application/octet-stream";

pub(crate) fn octet_stream(body: impl IntoResponse) -> Response {
    ([(header::CONTENT_TYPE, OCTET_STREAM)], body).into_response()
}

impl ApiState {
    pub(crate) fn caller(&self) -> Result<&Caller> {
        self.caller
            .as_deref()
            .ok_or_else(|| Error::internal("an API call ran outside a request"))
    }

    // Sign-ins run only on the leader, since they end by opening a session.
    pub(crate) fn lead(&self) -> Result<()> {
        if self.leadership.follows() {
            return Err(Error::not_leader(self.leadership.leader_address()));
        }
        Ok(())
    }

    pub(crate) async fn call<R: Request>(&self, request: R) -> Result<R::Reply> {
        let caller = self.caller()?;
        if let Some(id) = request.request_id() {
            activity::note_request(id);
        }
        self.controller.call_as(caller.requester(), request).await
    }

    // Makes a request that needs a worker online. A worker that is still on its
    // way back to a new leader gets the time to connect.
    pub(crate) async fn call_worker<R: Request>(
        &self,
        request: impl Fn() -> R,
    ) -> Result<R::Reply> {
        loop {
            match self.call(request()).await {
                Err(error) if error.is_busy() && self.commits.workers_returning() => {
                    time::sleep(RETURN_POLL_INTERVAL).await;
                }
                answer => return answer,
            }
        }
    }

    // A control request's reply as the JSON body of the answer.
    pub(crate) async fn reply<R: Request>(&self, request: R) -> Result<Json<R::Reply>> {
        self.call(request).await.map(Json)
    }

    // The request's transfer, claimed for its caller.
    pub(crate) fn transfer(&self, headers: &HeaderMap) -> Result<Option<TransferId>> {
        let transfer = net::header(headers, TRANSFER_HEADER, "transfer session ID")?;
        if let Some(transfer) = transfer {
            self.transfers.claim(transfer, &self.caller()?.principal)?;
        }
        Ok(transfer)
    }
}

// Never, for a client whose socket is elsewhere; its relay ends when the
// connection that carries it closes.
pub(crate) async fn client_disconnected(descriptor: Option<Arc<OwnedFd>>) -> Result<()> {
    match descriptor {
        Some(descriptor) => Ok(net::peer_closed(&*descriptor).await?),
        None => future::pending().await,
    }
}

pub(crate) async fn proxy_session(
    upgraded: upgrade::Upgraded,
    mut guest: impl Stream,
    descriptor: Option<Arc<OwnedFd>>,
) -> Result<()> {
    let mut client = rt::TokioIo::new(upgraded);
    let relay = async { net::copy(&mut client, &mut guest).await.map(|_| ()) };
    tokio::select! {
        result = relay => Ok(result?),
        result = client_disconnected(descriptor) => Ok(result?),
    }
}
