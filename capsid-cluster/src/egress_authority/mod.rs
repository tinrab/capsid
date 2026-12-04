use std::{num::NonZeroU64, path::Path, sync::Arc};

use capsid_cluster_registry::{Worker, placement::require_online_worker};
use capsid_egress::grants::{self, Handle, Scope};
use capsid_egress_authority::{Action, AuthorityRequest, AuthorityRoute, Termination};
use capsid_error::{Error, Result};
use capsid_host::secret::{HostKey, Value};
use capsid_model::{
    AttemptId, ClusterId, EgressPolicy, InstanceId, NodeId, time::UnixMillis, versions,
    worker::CleanupState,
};
use capsid_placement::node::Capability;
use capsid_store::ControllerStore;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

// The egress gateway calls served at once, by the Unix API and by the cluster
// listener alike.
pub const MAX_CALLS: usize = 16;

// A reply body that erases its bytes and holds its call's permit until the reply is sent.
pub struct SecretBody {
    value: Value,
    _permit: OwnedSemaphorePermit,
}

impl SecretBody {
    pub fn new(value: Value, permit: OwnedSemaphorePermit) -> Self {
        Self {
            value,
            _permit: permit,
        }
    }
}

impl AsRef<[u8]> for SecretBody {
    fn as_ref(&self) -> &[u8] {
        self.value.expose()
    }
}

// Takes one of the `MAX_CALLS` permits, or refuses the call while all are held.
pub fn admit(calls: &Arc<Semaphore>) -> Result<OwnedSemaphorePermit> {
    Arc::clone(calls)
        .try_acquire_owned()
        .map_err(|_| Error::busy("gateway authority capacity exhausted"))
}

pub fn require(
    store: &ControllerStore,
    root: &Path,
    node: NodeId,
    policy: EgressPolicy,
) -> Result<()> {
    if policy.policy().is_none() {
        return Ok(());
    }

    require_online_worker(store, root, node, &[Capability::RestrictedEgress])
        .map(drop)
        .map_err(|error| {
            Error::denied("selected worker does not support restricted network authority")
                .with_source(error)
        })
}

// Every refusal reads the same, so a worker learns nothing about other scopes.
pub(crate) fn denied() -> Error {
    Error::denied("enrolled network authority denied")
}

pub(crate) struct EgressCall {
    pub request: AuthorityRequest,
    pub channel: AuthorityRoute,
}

impl EgressCall {
    pub(crate) fn termination(&self) -> Option<AttemptId> {
        match &self.request.action {
            Action::Terminated { owner, .. } => Some(owner.attempt),
            _ => None,
        }
    }
}

pub(crate) enum Reply {
    Grant(Handle),
    Account(grants::Response),
    Credential(Vec<u8>),
    Done,
}

impl Reply {
    pub(crate) fn encode(self) -> Result<Vec<u8>> {
        Ok(match self {
            Self::Grant(handle) => serde_json::to_vec(&handle)?,
            Self::Account(response) => serde_json::to_vec(&response)?,
            // The credential endpoint returns only bounded raw bytes, never JSON values.
            Self::Credential(bytes) => bytes,
            Self::Done => serde_json::to_vec(&())?,
        })
    }
}

struct Owner<'a> {
    store: &'a mut ControllerStore,
    cluster: ClusterId,
    node: NodeId,
    now: UnixMillis,
}

pub(crate) fn execute(
    worker: Worker<'_>,
    request: AuthorityRequest,
    channel: AuthorityRoute,
    key: Option<&HostKey>,
) -> Result<Reply> {
    let credential_action = matches!(&request.action, Action::Credential { .. });
    if request.version != versions::CLUSTER_PROTOCOL
        || credential_action != (channel == AuthorityRoute::Credential)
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
    registry.with_execution(peer, session, epoch, now, |report| {
        if !report.has(Capability::RestrictedEgress) {
            return Err(denied());
        }

        let mut owner = Owner {
            store,
            cluster,
            node: session.node,
            now: now.wall,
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
        Ok(Reply::Credential(value.expose().to_vec()))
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
                    return Ok(Reply::Done);
                }
                return Err(denied());
            }

            if instance.worker != Some(self.node) {
                return Err(denied());
            }
        }

        self.store.confirm_egress_termination(&scope, self.now)?;
        Ok(Reply::Done)
    }
}

#[cfg(test)]
mod tests;
