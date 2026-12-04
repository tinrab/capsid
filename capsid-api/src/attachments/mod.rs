mod copy;
mod session;

use std::{os::fd::OwnedFd, path::Path, sync::Arc, time::Duration};

use axum::{
    Json,
    extract::Request,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use capsid_client::Stream;
use capsid_host::{StateLayout, net::hop};
use capsid_model::{
    AttemptId, Instance, NodeId, ObservedState, api::DELEGATION_HEADER, logs::LogStream,
};
use capsid_store::{ControllerStore, PoolAccess};
use capsid_placement::node::{Capability, NodeAddress};
use capsid_vmm::Channel;
pub use copy::open_copy;
use hyper::upgrade::OnUpgrade;
use serde::{Deserialize, Serialize};
pub use session::attach_session;

use super::{ApiState, PeerSocket, control::instances::Select, proxy_session, switching_protocols};
use capsid_attachment::{self as attachment, Access, Operation, Target, direct::{self, Held}};
use capsid_cluster as cluster;
use capsid_cluster_protocol::relay::Plan;
use capsid_attempt::SupervisorConfig;
use capsid_attachment::selection::{Selection, Purpose};
use capsid_error::{Error, Result};

const REMOTE_RESPONSE_TIMEOUT: Duration = Duration::from_secs(3);

pub const UPGRADE_TIMEOUT: Duration = Duration::from_secs(5);

impl ApiState {
    pub async fn attachment_target(
        &self,
        target: String,
        attempt: Option<AttemptId>,
        purpose: Purpose,
    ) -> Result<Selection> {
        self.call(Select {
            target,
            attempt,
            purpose,
        })
        .await
    }

    pub async fn remote_control(
        &self,
        target: Target,
        request_id: String,
        action: capsid_protocol::GuestAction,
        proxy: bool,
    ) -> Result<Response> {
        if let Some(plan) = self.relay_plan(target.node, proxy).await? {
            let operation = Operation::Control { request_id, action };
            return self.delegate(plan, target, operation, Held::slot(())).await;
        }

        let mut channel = self
            .cluster
            .attachments
            .open(target, Operation::Control { request_id, action })
            .await?;
        let result: capsid_protocol::GuestResult = capsid_host::with_deadline(
            REMOTE_RESPONSE_TIMEOUT,
            "remote command response (its outcome may be uncertain)",
            attachment::result(&mut channel),
        )
        .await??;
        Ok(Json(result).into_response())
    }
}

impl ApiState {
    pub async fn guest_control(
        &self,
        selection: Selection,
        request_id: String,
        action: capsid_protocol::GuestAction,
        proxy: bool,
    ) -> Result<Response> {
        match selection {
            Selection::Remote { target } => {
                self.remote_control(target, request_id, action, proxy).await
            }
            Selection::Local {
                channel: Some(channel),
                attempt,
                running: true,
            } => {
                let result = tokio::task::spawn_blocking(move || {
                    channel.request(attempt, &request_id, action)
                })
                .await??;
                Ok(Json(result).into_response())
            }
            Selection::Local { .. } | Selection::Complete { .. } => {
                Err(Error::conflict("guest commands require a running instance"))
            }
        }
    }
}

pub fn accepts_proxy(headers: &HeaderMap) -> bool {
    headers.get(DELEGATION_HEADER).is_some_and(|v| v == "1")
}

pub fn delegated(value: direct::Delegation) -> Response {
    (
        StatusCode::ACCEPTED,
        [(DELEGATION_HEADER, "1"), ("cache-control", "no-store")],
        Json(value),
    )
        .into_response()
}

impl ApiState {
    // A client that can follow a delegation reaches a remote worker through
    // its relay instead of through this controller.
    pub async fn relay_plan(&self, node: NodeId, proxy: bool) -> Result<Option<Plan>> {
        if !proxy {
            return Ok(None);
        }
        self.cluster.attachment_plan(node).await
    }

    pub async fn delegate(
        &self,
        plan: Plan,
        target: Target,
        operation: Operation,
        held: Held,
    ) -> Result<Response> {
        let delegation = self
            .cluster
            .delegate_attachment(plan, target, operation, held)
            .await?;
        if let NodeAddress::Libp2p { peer } = delegation.destination {
            self.delegations
                .issue(&self.caller()?.principal, delegation.proxy, peer)?;
        }
        Ok(delegated(delegation))
    }
}

// The client side of an upgraded attachment.
pub struct Client {
    pub upgrade: OnUpgrade,
    pub peer: Arc<OwnedFd>,
    pub proxy: bool,
}

impl Client {
    pub fn accept(
        request: &mut Request,
        PeerSocket(peer): PeerSocket,
        protocol: &str,
        purpose: &str,
    ) -> Result<Self> {
        let peer = peer.ok_or_else(|| {
            Error::busy(format!("cannot retain {purpose} client socket identity"))
        })?;
        if !hop::requests_upgrade(request.headers(), protocol) {
            return Err(Error::invalid(format!(
                "{purpose} requires a {protocol} HTTP upgrade"
            )));
        }

        Ok(Self {
            proxy: accepts_proxy(request.headers()),
            upgrade: hyper::upgrade::on(request),
            peer,
        })
    }

    // Relays the client to `guest` once it switches protocols, holding
    // `held` until the relay ends or `limit` expires.
    pub fn relay(
        self,
        guest: impl Stream + 'static,
        held: impl Send + 'static,
        limit: Option<Duration>,
        protocol: &'static str,
    ) -> Response {
        let Self { upgrade, peer, .. } = self;
        tokio::spawn(async move {
            let _held = held;
            let Ok(Ok(upgraded)) = tokio::time::timeout(UPGRADE_TIMEOUT, upgrade).await else {
                return;
            };
            let relay = proxy_session(upgraded, guest, peer);
            match limit {
                Some(limit) => {
                    let _ = tokio::time::timeout(limit, relay).await;
                }
                None => {
                    let _ = relay.await;
                }
            }
        });
        switching_protocols(protocol)
    }
}
