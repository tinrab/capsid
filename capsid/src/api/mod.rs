mod access;
mod activity;
mod attachments;
mod bundles;
mod cache;
mod checkpoints;
mod cluster;
mod control;
mod delegations;
mod egress;
mod files;
mod groups;
mod images;
mod instances;
mod ledgers;
mod network;
mod networks;
mod peer;
mod pools;
mod projects;
mod registry_logins;
mod relocations;
mod secrets;
mod server;
mod sessions;
mod tcp;
mod templates;
mod transfers;
mod volumes;
mod workloads;
mod workspaces;

use std::{
    collections::HashSet,
    os::fd::{AsFd, OwnedFd},
    path::PathBuf,
    sync::{Arc, Mutex},
};

pub(crate) use access::Transport;
pub(crate) use attachments::{Purpose, Selection, select};
use axum::{
    Json,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use capsid_client::Stream;
use capsid_host::net;
use capsid_model::{AttemptId, RuntimeMode, TransferId, api::TRANSFER_HEADER};
use capsid_store::Commits;
use serde::{Deserialize, Serialize};
pub(crate) use server::{Config, bind, serve};
use tokio::sync::Semaphore;

pub use capsid_attachment::AttachmentUsage;
use crate::{access::Caller, cluster::Service};
use capsid_controller::{self as controller, Request};
use capsid_artifact::ArtifactCache;
use capsid_error::{Error, Result};

pub(crate) const UPLOAD_CONCURRENCY: u32 = 2;

#[derive(Debug, Serialize, Deserialize)]
pub struct Health {
    pub api_version: u32,

    pub mode: RuntimeMode,

    pub managed_secret_key_configured: bool,

    #[serde(default)]
    pub remote_attachment_channels: Option<AttachmentUsage>,

    pub max_published_ports: usize,

    pub max_routed_targets: usize,

    pub historical_attempt_capacity: usize,
}

pub(crate) struct GuestEndpoint {
    pub(crate) channel: capsid_vmm::Channel,

    pub(crate) attempt: AttemptId,
}

#[derive(Clone)]
struct PeerSocket(Option<Arc<OwnedFd>>);

impl
    axum::extract::connect_info::Connected<
        axum::serve::IncomingStream<'_, tokio::net::UnixListener>,
    > for PeerSocket
{
    fn connect_info(stream: axum::serve::IncomingStream<'_, tokio::net::UnixListener>) -> Self {
        Self(stream.io().as_fd().try_clone_to_owned().ok().map(Arc::new))
    }
}

#[derive(Clone)]
struct ApiState {
    secret_key_configured: bool,
    cluster: Arc<Service>,
    root: Arc<PathBuf>,
    controller: controller::Channel,
    uploads: Arc<Semaphore>,
    sessions: Arc<Semaphore>,
    copies: Arc<Semaphore>,
    egress_calls: Arc<Semaphore>,
    management_attachments: Arc<Mutex<HashSet<AttemptId>>>,
    mode: RuntimeMode,
    cache: ArtifactCache,

    commits: Arc<Commits>,

    api_listen: Option<std::net::SocketAddr>,

    open_sessions: Arc<sessions::Sessions>,

    transfers: Arc<transfers::Transfers>,

    delegations: Arc<delegations::Delegations>,

    // Set for each request by its extractor; the router's own copy has none.
    caller: Option<Arc<Caller>>,
}

fn switching_protocols(protocol: &'static str) -> Response {
    (
        StatusCode::SWITCHING_PROTOCOLS,
        [(header::CONNECTION, "upgrade"), (header::UPGRADE, protocol)],
    )
        .into_response()
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let status = StatusCode::from_u16(self.category().status())
            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        (status, Json(self)).into_response()
    }
}

impl ApiState {
    fn caller(&self) -> Result<&Caller> {
        self.caller
            .as_deref()
            .ok_or_else(|| Error::internal("an API call ran outside a request"))
    }

    async fn call<R: Request>(&self, request: R) -> Result<R::Reply> {
        let caller = self.caller()?;
        if let Some(id) = request.request_id() {
            activity::note_request(id);
        }
        self.controller
            .call_as(caller.scope(), Some(caller.principal.clone()), request)
            .await
    }
}

impl ApiState {
    // The request's transfer, claimed for its caller.
    fn transfer(&self, headers: &HeaderMap) -> Result<Option<TransferId>> {
        let transfer = headers
            .get(TRANSFER_HEADER)
            .map(|value| {
                value
                    .to_str()
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .ok_or_else(|| Error::invalid("invalid transfer session ID"))
            })
            .transpose()?;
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

#[cfg(test)]
mod tests;
