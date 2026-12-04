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
use capsid_store::{
    ControllerStore, PoolAccess,
    node::{Capability, NodeAddress},
};
use capsid_vmm::Channel;
pub(crate) use copy::open_copy;
use hyper::upgrade::OnUpgrade;
use serde::{Deserialize, Serialize};
pub(crate) use session::attach_session;

use super::{ApiState, PeerSocket, control::instances::Select, proxy_session, switching_protocols};
use capsid_attachment::{self as attachment, Access, Operation, Target, direct::{self, Held}};
use crate::cluster;
use capsid_cluster_protocol::relay::Plan;
use capsid_attempt::SupervisorConfig;
use capsid_error::{Error, Result};

const REMOTE_RESPONSE_TIMEOUT: Duration = Duration::from_secs(3);

pub(crate) const UPGRADE_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Selection {
    Local {
        channel: Option<Channel>,
        attempt: AttemptId,
        running: bool,
    },
    Remote {
        target: Target,
    },
    Complete {
        result: capsid_protocol::GuestResult,
    },
}

pub(crate) fn check_expected(instance: &Instance, expected: Option<AttemptId>) -> Result<()> {
    if expected.is_some_and(|attempt| attempt != instance.attempt) {
        return Err(Error::conflict(
            "selected VM attempt changed; command was not rerun",
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Purpose {
    Logs { offset: u64, stream: LogStream },

    Command,

    Result,
}

pub(crate) fn select(
    store: &ControllerStore,
    root: &Path,
    target: &str,
    attempt: Option<AttemptId>,
    purpose: Purpose,
) -> Result<Selection> {
    let instance = store.find_instance(target)?;
    store.pool_access(instance.id, PoolAccess::Lease(&capsid_host::boot_time()?))?;
    match purpose {
        Purpose::Logs { offset, stream } => {
            select_logs(store, root, &instance, attempt, offset, stream)
        }
        Purpose::Command => select_command(store, root, &instance, attempt),
        Purpose::Result => select_result(store, root, &instance, attempt),
    }
}

fn select_logs(
    store: &ControllerStore,
    root: &Path,
    instance: &Instance,
    attempt: Option<AttemptId>,
    offset: u64,
    stream: LogStream,
) -> Result<Selection> {
    let attempt = attempt.unwrap_or(instance.attempt);
    if instance.worker.is_some()
        && let Some(log) = store.get_remote_completion_log(instance.id, attempt, stream)?
    {
        return Ok(Selection::Complete {
            result: log.chunk(offset),
        });
    }

    store.find_attempt(&instance.id.to_string(), attempt)?;
    if instance
        .completion
        .as_ref()
        .is_some_and(|c| c.attempt.id == attempt)
        && let Some(log) = store.get_completion_log(instance.id, stream)?
    {
        return Ok(Selection::Complete {
            result: log.chunk(offset),
        });
    }

    if let Some(node) = instance.worker {
        capsid_cluster_registry::placement::require_online_worker(store, root, node, &[Capability::Attachments])?;
        return Ok(Selection::Remote {
            target: Target {
                node,
                instance: instance.id,
                attempt,
            },
        });
    }
    Ok(Selection::Local {
        channel: None,
        attempt,
        running: false,
    })
}

fn select_result(
    store: &ControllerStore,
    root: &Path,
    instance: &Instance,
    attempt: Option<AttemptId>,
) -> Result<Selection> {
    let attempt = attempt.unwrap_or(instance.attempt);
    store.find_attempt(&instance.id.to_string(), attempt)?;
    if let Some(node) = instance.worker {
        capsid_cluster_registry::placement::require_online_worker(store, root, node, &[Capability::Attachments])?;
        return Ok(Selection::Remote {
            target: Target {
                node,
                instance: instance.id,
                attempt,
            },
        });
    }

    Ok(Selection::Local {
        channel: None,
        attempt,
        running: false,
    })
}

fn select_command(
    store: &ControllerStore,
    root: &Path,
    instance: &Instance,
    expected: Option<AttemptId>,
) -> Result<Selection> {
    if expected.is_some_and(|attempt| attempt != instance.attempt) {
        return Err(Error::conflict(
            "selected VM attempt changed; command was not rerun",
        ));
    }

    if let Some(node) = instance.worker {
        if expected.is_none() {
            return Err(Error::conflict(
                "remote exec requires expected_attempt, so a retry never runs in a new VM",
            ));
        }

        let target = Target {
            node,
            instance: instance.id,
            attempt: instance.attempt,
        };
        attachment::check(store, &target, Access::Application)?;
        capsid_cluster_registry::placement::require_online_worker(store, root, node, &[Capability::Attachments])?;
        return Ok(Selection::Remote { target });
    }

    if store.checkpoint_busy(instance.id)? || store.template_busy(instance.id)? {
        return Err(Error::conflict(
            "instance is owned by an active checkpoint or template capture",
        ));
    }

    let channel = capsid_host::read_json_optional::<SupervisorConfig>(
        &root.attempt(instance.attempt).supervisor(),
    )?
    .map(|config| Channel::of(root, &config.launch()));
    Ok(Selection::Local {
        channel,
        attempt: instance.attempt,
        running: matches!(instance.observed, ObservedState::Running { .. }),
    })
}

impl ApiState {
    pub(crate) async fn attachment_target(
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

    pub(crate) async fn remote_control(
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
    pub(crate) async fn guest_control(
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

pub(crate) fn accepts_proxy(headers: &HeaderMap) -> bool {
    headers.get(DELEGATION_HEADER).is_some_and(|v| v == "1")
}

pub(crate) fn delegated(value: direct::Delegation) -> Response {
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
pub(crate) struct Client {
    pub(crate) upgrade: OnUpgrade,
    pub(crate) peer: Arc<OwnedFd>,
    pub(crate) proxy: bool,
}

impl Client {
    pub(crate) fn accept(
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
