mod bundles;
mod copy;
mod session;

use std::{os::fd::OwnedFd, sync::Arc, time::Duration};

use axum::{
    Json,
    extract::Request,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use capsid_attachment::{
    Operation, Target,
    direct::{self, Held},
    selection::{Purpose, Selection},
};
use capsid_client::Stream;
use capsid_cluster_protocol::relay::Plan;
use capsid_error::{Error, Result};
use capsid_host::{net, net::hop};
use capsid_model::{
    AttemptId, DesiredState, Instance, NodeId, ObservedState, WAKE_WAIT_MS, api::DELEGATION_HEADER,
};
use capsid_placement::node::NodeAddress;
use capsid_protocol::{GuestAction, GuestResult};
use hyper::upgrade::{self, OnUpgrade};
use tokio::time;

use crate::{
    ApiState, PeerSocket,
    control::instances::{Select, Wake},
    proxy_session,
};

pub(crate) use crate::attachments::{
    bundles::deliver_bundles,
    copy::open_copy,
    session::{attach_session, open_session},
};

pub(crate) const UPGRADE_TIMEOUT: Duration = Duration::from_secs(5);

const WAKE_TIMEOUT: Duration = Duration::from_millis(WAKE_WAIT_MS);

// How often a call looks at the sandbox it woke.
const WAKE_POLL_INTERVAL: Duration = Duration::from_millis(100);

impl ApiState {
    pub(crate) async fn attachment_target(
        &self,
        target: String,
        attempt: Option<AttemptId>,
        purpose: Purpose,
    ) -> Result<Selection> {
        let target = match purpose {
            Purpose::Command | Purpose::Files => self.awake(&target).await?.id.to_string(),
            Purpose::Logs { .. } | Purpose::Result => target,
        };
        self.call_worker(|| Select {
            target: target.clone(),
            attempt,
            purpose,
        })
        .await
    }

    // Wakes a sleeping sandbox and waits until it runs and is ready again, or
    // only runs at the deadline; any other sandbox is returned as it is.
    pub(crate) async fn awake(&self, target: &str) -> Result<Instance> {
        let deadline = time::Instant::now() + WAKE_TIMEOUT;
        let mut target = target.to_owned();
        let mut slept = false;
        loop {
            let instance = self
                .call_worker(|| Wake {
                    target: target.clone(),
                })
                .await?;
            // One whose checkpoint can't bring it back no longer sleeps, but
            // still has to boot.
            if instance.serves_traffic() || !slept && instance.awake() {
                return Ok(instance);
            }

            if slept && instance.desired != DesiredState::Running && instance.sleep.is_none() {
                return Err(Error::conflict(format!(
                    "sandbox {} was stopped while it woke",
                    instance.spec.name
                )));
            }

            slept = true;
            if time::Instant::now() >= deadline {
                return if instance.is_running() {
                    Ok(instance)
                } else {
                    Err(not_awake(&instance))
                };
            }

            // Name reuse can't send a later look to another sandbox.
            target = instance.id.to_string();
            time::sleep(WAKE_POLL_INTERVAL).await;
        }
    }

    // Like `awake`, but also waits until the checkpoint that the sandbox woke
    // from is settled, so that the caller can take another one at once.
    pub(crate) async fn wake(&self, mut target: String) -> Result<Instance> {
        let deadline = time::Instant::now() + WAKE_TIMEOUT;
        loop {
            let instance = self.awake(&target).await?;
            if instance.sleep.is_none() || time::Instant::now() >= deadline {
                return Ok(instance);
            }

            target = instance.id.to_string();
            time::sleep(WAKE_POLL_INTERVAL).await;
        }
    }

    // Sends a guest command and answers with its result: through a relay
    // the client follows, when there is one and it accepts it, or through
    // this controller.
    pub(crate) async fn guest_control(
        &self,
        selection: Selection,
        request_id: String,
        action: GuestAction,
        proxy: bool,
    ) -> Result<Response> {
        if let Selection::Worker { target } = &selection
            && let Some(plan) = self.relay_plan(target.node, proxy).await?
        {
            let operation = Operation::Control { request_id, action };
            return self
                .delegate(plan, target.clone(), operation, Held::slot(()))
                .await;
        }

        let result = self.guest_result(selection, request_id, action).await?;
        Ok(Json(result).into_response())
    }

    // Sends a guest command through this controller and returns its result.
    pub(crate) async fn guest_result(
        &self,
        selection: Selection,
        request_id: String,
        action: GuestAction,
    ) -> Result<GuestResult> {
        match selection {
            Selection::Worker { target } => {
                self.cluster
                    .attachments
                    .request(target, Operation::Control { request_id, action })
                    .await
            }
            Selection::Complete { .. } => {
                Err(Error::conflict("guest commands require a running instance"))
            }
        }
    }

    // A client that can follow a delegation reaches a worker through its
    // relay instead of through this controller.
    pub(crate) async fn relay_plan(&self, node: NodeId, proxy: bool) -> Result<Option<Plan>> {
        if !proxy {
            return Ok(None);
        }
        self.cluster.attachment_plan(node).await
    }

    pub(crate) async fn delegate(
        &self,
        plan: Plan,
        target: Target,
        operation: Operation,
        held: Held,
    ) -> Result<Response> {
        let proxy = plan.proxy;
        let delegation = self
            .cluster
            .delegate_attachment(plan, target, operation, held)
            .await?;
        if let NodeAddress::Libp2p { peer } = delegation.destination {
            self.delegations
                .issue(&self.caller()?.principal, proxy, peer)?;
        }
        Ok(delegated(delegation))
    }
}

pub(crate) fn accepts_proxy(headers: &HeaderMap) -> bool {
    headers
        .get(DELEGATION_HEADER)
        .is_some_and(|value| value == "1")
}

pub(crate) fn delegated(value: direct::Delegation) -> Response {
    (
        StatusCode::ACCEPTED,
        [
            (DELEGATION_HEADER, "1"),
            (header::CACHE_CONTROL.as_str(), "no-store"),
        ],
        Json(value),
    )
        .into_response()
}

// The client side of an upgraded attachment.
pub(crate) struct Client {
    pub upgrade: OnUpgrade,

    pub peer: Option<Arc<OwnedFd>>,

    pub proxy: bool,
}

impl Client {
    pub(crate) fn accept(
        request: &mut Request,
        peer: &PeerSocket,
        protocol: &str,
        purpose: &str,
    ) -> Result<Self> {
        if !hop::requests_upgrade(request.headers(), protocol) {
            return Err(Error::invalid(format!(
                "{purpose} requires a {protocol} HTTP upgrade"
            )));
        }

        Ok(Self {
            proxy: accepts_proxy(request.headers()),
            upgrade: upgrade::on(request),
            peer: peer.socket(),
        })
    }

    // Relays the client to `guest` once it switches protocols, holding
    // `held` until the relay ends or `limit` expires.
    pub(crate) fn relay(
        self,
        guest: impl Stream + 'static,
        held: impl Send + 'static,
        limit: Option<Duration>,
        protocol: &'static str,
    ) -> Response {
        let Self { upgrade, peer, .. } = self;
        tokio::spawn(async move {
            let _held = held;
            let Ok(Ok(upgraded)) = time::timeout(UPGRADE_TIMEOUT, upgrade).await else {
                return;
            };
            let relay = proxy_session(upgraded, guest, peer);
            match limit {
                Some(limit) => {
                    let _ = time::timeout(limit, relay).await;
                }
                None => {
                    let _ = relay.await;
                }
            }
        });
        net::switching_protocols(protocol)
    }
}

fn not_awake(instance: &Instance) -> Error {
    let reason = match &instance.observed {
        ObservedState::Pending {
            reason: Some(reason),
            ..
        } => reason.to_string(),
        _ => instance
            .sleep_error
            .clone()
            .unwrap_or_else(|| "it is still waking".to_owned()),
    };
    Error::busy(format!(
        "sandbox {} did not wake within {} seconds: {reason}",
        instance.spec.name,
        WAKE_TIMEOUT.as_secs()
    ))
}
