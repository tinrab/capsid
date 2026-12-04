use std::{num::NonZeroU64, path::Path};

use capsid_egress::grants::{self, Handle, Scope};
use capsid_host::secret::HostKey;
use capsid_model::{
    AttemptId, ClusterId, EgressPolicy, InstanceId, NodeId, ProcessIdentity,
    cluster::WorkerSession, time::BootId, versions, worker::CleanupState,
};
use capsid_store::{ControllerStore, node::Capability};
use serde::{Deserialize, Serialize};

use super::dispatch::{Reply, Worker};
use capsid_error::{Error, Result};

pub(crate) const BODY_LIMIT: usize = 8192;
pub(crate) const RESPONSE_LIMIT: usize = 2 * 1024 * 1024;

mod worker;

pub(crate) use worker::{Authority, Source};

pub(crate) fn require(
    store: &ControllerStore,
    root: &Path,
    node: NodeId,
    policy: EgressPolicy,
) -> Result<()> {
    if policy.policy().is_none() {
        return Ok(());
    }

    super::require_online_worker(store, root, node, &[Capability::RestrictedEgress])
        .map(drop)
        .map_err(|error| {
            Error::denied("selected worker does not support restricted network authority")
                .with_source(error)
        })
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AuthorityRequest {
    pub(crate) version: u32,
    pub(crate) session: WorkerSession,
    pub(crate) action: Action,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Termination {
    pub(crate) instance: InstanceId,
    pub(crate) attempt: AttemptId,
    pub(crate) host_boot_id: BootId,
    pub(crate) supervisor: Option<ProcessIdentity>,
    pub(crate) cleanup: CleanupState,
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

// Every refusal reads the same, so a worker learns nothing about other scopes.
fn denied() -> Error {
    Error::denied("enrolled network authority denied")
}

struct Owner<'a> {
    store: &'a mut ControllerStore,
    cluster: ClusterId,
    node: NodeId,
    now: i64,
}

pub(crate) fn execute(
    worker: Worker<'_>,
    request: AuthorityRequest,
    channel: Channel,
    key: Option<&HostKey>,
) -> Result<Reply> {
    let credential_action = matches!(&request.action, Action::Credential { .. });
    if request.version != versions::CLUSTER_PROTOCOL
        || credential_action != (channel == Channel::Credential)
    {
        return Err(denied());
    }

    let Worker {
        registry,
        store,
        peer,
        epoch,
        now,
        ..
    } = worker;
    let cluster = registry.identity.info.id;
    let session = request.session;
    registry.with_execution(peer, session, epoch, |report| {
        if !report.has(Capability::RestrictedEgress) {
            return Err(denied());
        }

        let mut owner = Owner {
            store,
            cluster,
            node: session.node,
            now: i64::try_from(now.as_ms())?,
        };
        match request.action {
            Action::Launch {
                instance,
                attempt,
                command,
            } => owner.launch(instance, attempt, command),
            Action::Account { request } => owner.account(request),
            Action::Credential { request } => owner.credential(request, key),
            Action::Terminated {
                owner: scope,
                proof,
            } => owner.terminated(scope, proof),
        }
    })
}

impl Owner<'_> {
    fn owns(&self, scope: &Scope) -> Result<()> {
        if scope.cluster != Some(self.cluster) || scope.node != self.node {
            return Err(denied());
        }
        Ok(())
    }

    fn launch(
        &mut self,
        instance: InstanceId,
        attempt: AttemptId,
        command: NonZeroU64,
    ) -> Result<Reply> {
        self.store
            .accepted_execution_instance(self.node, instance, attempt, command)?;
        let grant = self.store.ensure_egress_grant(
            Scope {
                cluster: Some(self.cluster),
                node: self.node,
                instance,
                attempt,
            },
            self.now,
        )?;
        Ok(Reply::Grant(Handle {
            grant: grant.id,
            scope: grant.scope,
        }))
    }

    fn account(&mut self, request: grants::Request) -> Result<Reply> {
        self.owns(&request.handle.scope)?;
        Ok(Reply::Account(self.store.egress_request(
            &request.handle,
            request.action,
            self.now,
        )?))
    }

    fn credential(
        &mut self,
        request: grants::CredentialRequest,
        key: Option<&HostKey>,
    ) -> Result<Reply> {
        self.owns(&request.handle.scope)?;
        if request.version != versions::CLUSTER_PROTOCOL {
            return Err(denied());
        }

        let key = key.ok_or_else(|| Error::busy("broker credential authority unavailable"))?;
        let value =
            self.store
                .egress_credential(&request.handle, request.operation, key, self.now)?;
        // This endpoint returns only bounded raw bytes, never JSON values.
        Ok(Reply::Bytes(value.expose().to_vec()))
    }

    fn terminated(&mut self, scope: Scope, proof: Termination) -> Result<Reply> {
        self.owns(&scope)?;
        if proof.instance != scope.instance
            || proof.attempt != scope.attempt
            || proof.cleanup != CleanupState::TerminationConfirmed
        {
            return Err(denied());
        }

        if let Some(grant) = self.store.get_attempt_egress_grant(scope.attempt)? {
            // Historical cleanup follows the accepted grant owner even
            // when a newer attempt has moved to another worker.
            if grant.scope != scope {
                return Err(denied());
            }
        } else {
            let instance = self.store.find_instance(scope.instance)?;
            if instance.attempt != scope.attempt {
                if self
                    .store
                    .list_execution_attempts(instance.id)?
                    .iter()
                    .any(|attempt| attempt.id == scope.attempt)
                {
                    return Ok(Reply::Empty);
                }
                return Err(denied());
            }

            if instance.worker != Some(self.node) {
                return Err(denied());
            }
        }

        self.store.confirm_egress_termination(&scope, self.now)?;
        Ok(Reply::Empty)
    }
}

#[cfg(test)]
mod tests;
