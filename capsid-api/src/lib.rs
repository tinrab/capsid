mod access;
mod activity;
mod admission;
mod attachments;
mod bundles;
mod cache;
mod checkpoints;
mod cluster;
mod commits;
mod control;
mod delegations;
mod durables;
mod egress;
mod events;
mod files;
mod grants;
mod groups;
mod health;
mod hooks;
mod identity;
mod images;
mod instances;
mod issuers;
mod keyring;
mod ledgers;
mod metrics;
mod networks;
mod peer;
mod pools;
mod profiles;
mod projects;
mod rates;
mod registry_logins;
mod relocations;
mod scratch;
mod scripts;
mod secrets;
mod server;
mod sessions;
mod tcp;
mod tls;
mod tokens;
mod transfers;
mod usage;
mod volumes;
mod workloads;
mod workspaces;

use std::{
    collections::HashSet,
    os::fd::{AsFd, OwnedFd},
    path::PathBuf,
    sync::{Arc, Mutex},
};

use axum::{
    http::{HeaderMap, StatusCode, header},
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
pub use server::{Config, bind, serve};
use tokio::sync::Semaphore;

use crate::{access::Transport, tokens::Caller};

pub const UPLOAD_CONCURRENCY: u32 = 2;

struct GuestEndpoint {
    channel: capsid_runtime::Channel,

    attempt: AttemptId,
}

#[derive(Clone)]
struct PeerSocket(Option<Arc<OwnedFd>>);

impl PeerSocket {
    fn of(socket: impl AsFd) -> Self {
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
struct ApiState {
    keyring: Keyring,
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

    rates: Arc<rates::Rates>,

    requests: Arc<metrics::Requests>,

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
        self.controller.call_as(caller.requester(), request).await
    }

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

async fn client_disconnected(descriptor: Arc<OwnedFd>) -> Result<()> {
    Ok(net::peer_closed(&*descriptor).await?)
}

async fn proxy_session(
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
mod testing;

#[cfg(test)]
mod tests;
