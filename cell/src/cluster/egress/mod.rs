use std::{io, num::NonZeroU64, path::Path};

use serde::{Deserialize, Serialize};

use super::{registry::Registry, sessions::Session};
use crate::{
    domain::{AttemptId, EgressPolicy, InstanceId, NodeId, ProcessIdentity},
    egress::grants::{self, Handle, Scope},
    error::{Error, Result},
    host,
    node::Capability,
    secrets::HostKey,
    store::ControllerStore,
    versions,
    worker::CleanupState,
};

pub(crate) const BODY_LIMIT: usize = 8192;
pub(crate) const RESPONSE_LIMIT: usize = 2 * 1024 * 1024;

mod worker;

pub(crate) use worker::{Authority, MEMORY_MIB, Source};

pub(crate) fn require(root: &Path, node: NodeId, policy: EgressPolicy) -> Result<()> {
    if policy.policy().is_none() {
        return Ok(());
    }

    let (_, nodes) = super::worker_inventory(root)?
        .ok_or_else(|| Error::denied("enrolled network authority denied"))?;
    if !nodes.iter().any(|entry| {
        entry.id == node
            && entry.availability == super::Availability::Online
            && entry
                .report
                .as_ref()
                .is_some_and(|report| report.has(Capability::RestrictedEgress))
    }) {
        return Err(Error::denied(
            "selected worker does not support restricted network authority",
        ));
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub version: u32,
    pub session: Session,
    pub action: Action,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Termination {
    pub instance: InstanceId,
    pub attempt: AttemptId,
    pub host_boot_id: String,
    pub supervisor: Option<ProcessIdentity>,
    pub cleanup: CleanupState,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Action {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Channel {
    Grant,
    Credential,
}

pub(crate) fn execute(
    store: &mut ControllerStore,
    registry: &mut Registry<'_>,
    peer: &str,
    epoch: NonZeroU64,
    request: Request,
    channel: Channel,
    key: Option<&HostKey>,
) -> Result<Vec<u8>> {
    let credential = matches!(&request.action, Action::Credential { .. });
    if request.version != versions::CLUSTER || credential != (channel == Channel::Credential) {
        return Err(Error::denied("enrolled network authority denied"));
    }

    let cluster = registry.identity.info.id;
    let session = request.session;
    registry.with_execution(peer, session, epoch, |report| {
        if !report.has(Capability::RestrictedEgress) {
            return Err(Error::denied("enrolled network authority denied"));
        }

        let owner = |scope: &Scope| {
            if scope.cluster != Some(cluster) || scope.node != session.node {
                Err(Error::denied("enrolled network authority denied"))
            } else {
                Ok(())
            }
        };
        let now = i64::try_from(host::unix_millis()?)?;
        match request.action {
            Action::Launch {
                instance,
                attempt,
                command,
            } => {
                store.accepted_execution_instance(session.node, instance, attempt, command)?;
                let grant = store.ensure_egress_grant(
                    Scope {
                        cluster: Some(cluster),
                        node: session.node,
                        instance,
                        attempt,
                    },
                    now,
                )?;
                Ok(serde_json::to_vec(&Handle {
                    grant: grant.id,
                    scope: grant.scope,
                })?)
            }
            Action::Account { request } => {
                owner(&request.handle.scope)?;
                Ok(serde_json::to_vec(&store.egress_request(
                    &request.handle,
                    request.action,
                    now,
                )?)?)
            }
            Action::Credential { request } => {
                owner(&request.handle.scope)?;
                if request.version != versions::CLUSTER {
                    return Err(Error::denied("enrolled network authority denied"));
                }

                let key = key.ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::NotConnected,
                        "broker credential authority unavailable",
                    )
                })?;
                let value =
                    store.egress_credential(&request.handle, request.operation, key, now)?;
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
                    return Err(Error::denied("enrolled network authority denied"));
                }

                if let Some(grant) = store.get_attempt_egress_grant(scope.attempt)? {
                    // Historical cleanup follows the accepted grant owner even
                    // when a newer attempt has moved to another worker.
                    if grant.scope != scope {
                        return Err(Error::denied("enrolled network authority denied"));
                    }
                } else {
                    let instance = store.find_instance(scope.instance)?;
                    if instance.attempt != scope.attempt {
                        if store
                            .list_execution_attempts(instance.id)?
                            .iter()
                            .any(|attempt| attempt.id == scope.attempt)
                        {
                            return Ok(b"null".to_vec());
                        }
                        return Err(Error::denied("enrolled network authority denied"));
                    }
                    if instance.worker != Some(session.node) {
                        return Err(Error::denied("enrolled network authority denied"));
                    }
                }

                store.confirm_egress_termination(&scope, now)?;
                Ok(b"null".to_vec())
            }
        }
    })
}

#[cfg(test)]
mod tests;
