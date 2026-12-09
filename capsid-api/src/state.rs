use std::{
    collections::HashSet,
    os::fd::{AsFd, OwnedFd},
    path::PathBuf,
    sync::{Arc, Mutex},
};

use axum::{
    Json,
    http::{HeaderMap, header},
    response::{IntoResponse, Response},
};
use capsid_artifact::ArtifactCache;
use capsid_authority::Commits;
use capsid_client::Stream;
use capsid_cluster::Service;
use capsid_controller::{self as controller, Request};
use capsid_error::{Error, Result};
use capsid_host::{net, secret::Keyring};
use capsid_model::{AttemptId, RuntimeMode, TransferId, api::TRANSFER_HEADER};
use tokio::sync::Semaphore;

use crate::{activity, delegations, metrics, rates, sessions, tokens::Caller, transfers};

pub(crate) struct GuestEndpoint {
    pub(crate) channel: capsid_runtime::Channel,

    pub(crate) attempt: AttemptId,
}

#[derive(Clone)]
pub(crate) struct PeerSocket(pub(crate) Option<Arc<OwnedFd>>);

impl PeerSocket {
    pub(crate) fn of(socket: impl AsFd) -> Self {
        Self(socket.as_fd().try_clone_to_owned().ok().map(Arc::new))
    }
}

impl
    axum::extract::connect_info::Connected<
        axum::serve::IncomingStream<'_, tokio::net::UnixListener>,
    > for PeerSocket
{
    fn connect_info(stream: axum::serve::IncomingStream<'_, tokio::net::UnixListener>) -> Self {
        Self::of(stream.io())
    }
}

#[derive(Clone)]
pub(crate) struct ApiState {
    pub(crate) keyring: Keyring,
    pub(crate) cluster: Arc<Service>,
    pub(crate) root: Arc<PathBuf>,
    pub(crate) controller: controller::Channel,
    pub(crate) uploads: Arc<Semaphore>,
    pub(crate) sessions: Arc<Semaphore>,
    pub(crate) copies: Arc<Semaphore>,
    pub(crate) egress_calls: Arc<Semaphore>,
    pub(crate) management_attachments: Arc<Mutex<HashSet<AttemptId>>>,
    pub(crate) mode: RuntimeMode,
    pub(crate) cache: ArtifactCache,

    pub(crate) commits: Arc<Commits>,

    pub(crate) api_listen: Option<std::net::SocketAddr>,

    pub(crate) open_sessions: Arc<sessions::Sessions>,

    pub(crate) transfers: Arc<transfers::Transfers>,

    pub(crate) delegations: Arc<delegations::Delegations>,

    pub(crate) rates: Arc<rates::Rates>,

    pub(crate) requests: Arc<metrics::Requests>,

    // Set for each request by its extractor; the router's own copy has none.
    pub(crate) caller: Option<Arc<Caller>>,
}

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

    pub(crate) async fn call<R: Request>(&self, request: R) -> Result<R::Reply> {
        let caller = self.caller()?;
        if let Some(id) = request.request_id() {
            activity::note_request(id);
        }
        self.controller.call_as(caller.requester(), request).await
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

pub(crate) async fn client_disconnected(descriptor: Arc<OwnedFd>) -> Result<()> {
    Ok(net::peer_closed(&*descriptor).await?)
}

pub(crate) async fn proxy_session(
    upgraded: hyper::upgrade::Upgraded,
    mut guest: impl Stream,
    descriptor: Arc<OwnedFd>,
) -> Result<()> {
    let mut client = hyper_util::rt::TokioIo::new(upgraded);
    let relay = async { net::copy(&mut client, &mut guest).await.map(|_| ()) };
    tokio::select! {
        result = relay => Ok(result?),
        result = client_disconnected(descriptor) => Ok(result?),
    }
}
