//! Enrolled execution grants. Sessions authenticate owners independently of body claims.

use std::{io, num::NonZeroU64};

use serde::{Deserialize, Serialize};

use super::{registry::Registry, sessions::Session};
use crate::domain::{AttemptId, CleanupState, InstanceId, ProcessIdentity};
use crate::egress::grants::{self, Handle, Scope};
use crate::node::Capability;
use crate::store::ControllerStore;

/// Authenticated enrolled grant/accounting and raw credential contract.
pub const VERSION: u32 = 2;
pub(super) const PATH: &str = "/worker/v1/egress";
pub(super) const CREDENTIAL_PATH: &str = "/worker/v1/egress-credential";
pub(super) const BODY_LIMIT: usize = 8192;
pub(super) const RESPONSE_LIMIT: usize = 2 * 1024 * 1024;

#[cfg(test)]
mod tests;
mod worker;
pub(crate) use worker::{MEMORY_MIB, Source, Task};

pub(crate) fn require(
    root: &std::path::Path,
    node: crate::domain::NodeId,
    policy: crate::egress::EgressPolicy,
) -> io::Result<()> {
    if !matches!(policy, crate::egress::EgressPolicy::Restricted(_)) {
        return Ok(());
    }
    let (_, nodes) = super::worker_inventory(root)?.ok_or_else(denied)?;
    if !nodes.iter().any(|entry| {
        entry.id == node
            && entry.availability == super::Availability::Online
            && entry
                .report
                .as_ref()
                .is_some_and(|report| report.has(Capability::RestrictedEgress))
    }) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "selected worker does not support restricted network authority",
        ));
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    pub version: u32,
    pub session: Session,
    pub action: Action,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Termination {
    pub instance: InstanceId,
    pub attempt: AttemptId,
    pub host_boot_id: String,
    pub supervisor: Option<ProcessIdentity>,
    pub cleanup: CleanupState,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Action {
    Launch {
        instance: InstanceId,
        attempt: AttemptId,
        command: NonZeroU64,
    },
    Account {
        request: grants::Request,
    },
    Credential {
        request: grants::CredentialRequest,
    },
    Terminated {
        owner: Scope,
        proof: Termination,
    },
}

fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "enrolled network authority denied",
    )
}
fn store_error(error: crate::store::StoreError) -> io::Error {
    crate::error::BoundaryError::from(error).into_io()
}

pub(super) fn execute(
    store: &mut ControllerStore,
    registry: &mut Registry<'_>,
    peer: &str,
    epoch: NonZeroU64,
    body: &[u8],
    credential: bool,
    key: Option<&crate::secrets::HostKey>,
) -> io::Result<Vec<u8>> {
    if body.len() > BODY_LIMIT {
        return Err(denied());
    }
    let request: Request = serde_json::from_slice(body).map_err(|_| denied())?;
    if request.version != VERSION
        || matches!(&request.action, Action::Credential { .. }) != credential
    {
        return Err(denied());
    }
    let cluster = registry.identity.info.id;
    let session = request.session;
    registry.with_execution(peer, session, epoch, |report| {
        if !report.has(Capability::RestrictedEgress) {
            return Err(denied());
        }
        let owner = |scope: &Scope| {
            if scope.cluster != Some(cluster) || scope.node != session.node {
                Err(denied())
            } else {
                Ok(())
            }
        };
        let now = i64::try_from(crate::host::unix_millis()?).map_err(io::Error::other)?;
        match request.action {
            Action::Launch {
                instance,
                attempt,
                command,
            } => {
                store
                    .accepted_execution_instance(session.node, instance, attempt, command)
                    .map_err(store_error)?;
                let grant = store
                    .ensure_egress_grant(
                        Scope {
                            cluster: Some(cluster),
                            node: session.node,
                            instance,
                            attempt,
                        },
                        now,
                    )
                    .map_err(store_error)?;
                serde_json::to_vec(&Handle {
                    grant: grant.id,
                    scope: grant.scope,
                    generation: grant.generation,
                })
                .map_err(io::Error::other)
            }
            Action::Account { request } => {
                owner(&request.handle.scope)?;
                serde_json::to_vec(
                    &store
                        .egress_request(&request.handle, request.action, now)
                        .map_err(store_error)?,
                )
                .map_err(io::Error::other)
            }
            Action::Credential { request } => {
                owner(&request.handle.scope)?;
                if request.version != grants::CREDENTIAL_VERSION {
                    return Err(denied());
                }
                let key = key.ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::NotConnected,
                        "broker credential authority unavailable",
                    )
                })?;
                let value = store
                    .egress_credential(&request.handle, request.operation, key, now)
                    .map_err(store_error)?;
                // This endpoint returns only bounded raw bytes, never JSON values.
                Ok(value.expose().to_vec())
            }
            Action::Terminated {
                owner: scope,
                proof,
            } => {
                owner(&scope)?;
                if proof.instance != scope.instance
                    || proof.attempt != scope.attempt
                    || proof.cleanup != CleanupState::TerminationConfirmed
                {
                    return Err(denied());
                }
                if let Some(grant) = store
                    .egress_grant_for_attempt(scope.attempt)
                    .map_err(store_error)?
                {
                    // Historical cleanup follows the accepted grant owner even
                    // when a newer attempt has moved to another worker.
                    if grant.scope != scope {
                        return Err(denied());
                    }
                } else {
                    let instance = store
                        .get(&scope.instance.to_string())
                        .map_err(store_error)?;
                    if instance.attempt != scope.attempt {
                        if store
                            .execution_attempts(instance.id)
                            .map_err(store_error)?
                            .iter()
                            .any(|attempt| attempt.id == scope.attempt)
                        {
                            return Ok(b"null".to_vec());
                        }
                        return Err(denied());
                    }
                    if instance.worker != Some(session.node) {
                        return Err(denied());
                    }
                }
                store
                    .confirm_egress_termination(&scope, now)
                    .map_err(store_error)?;
                Ok(b"null".to_vec())
            }
        }
    })
}
