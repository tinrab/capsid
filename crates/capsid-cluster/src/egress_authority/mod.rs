use capsid_cluster_registry::{Worker, placement::require_online_worker};
use capsid_egress::lease::Answer;
use capsid_egress_authority::AuthorityRequest;
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    secret::{Keyring, Value},
};
use capsid_model::{EgressPolicy, NodeId, versions};
use capsid_placement::node::Capability;
use capsid_store::ControllerStore;
use tokio::sync::OwnedSemaphorePermit;

// The questions of network helpers that a controller answers at once.
pub(crate) const MAX_CALLS: usize = 64;

// A reply body that erases its bytes and holds its call's permit until the reply is sent.
pub(crate) struct SecretBody {
    value: Value,

    _permit: OwnedSemaphorePermit,
}

impl SecretBody {
    pub(crate) fn new(value: Value, permit: OwnedSemaphorePermit) -> Self {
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

pub fn require_egress(
    root: &StateRoot,
    store: &ControllerStore,
    node: NodeId,
    policy: EgressPolicy,
) -> Result<()> {
    if !policy.is_governed() {
        return Ok(());
    }

    require_online_worker(root, store, node, &[Capability::RestrictedEgress])
        .map(drop)
        .map_err(|error| {
            Error::denied("the selected worker can't hold a sandbox to an egress policy")
                .with_source(error)
        })
}

// Every refusal reads the same, so a worker learns nothing about other nodes.
pub(crate) fn denied() -> Error {
    Error::denied("enrolled network authority denied")
}

pub(crate) struct EgressCall(pub AuthorityRequest);

pub(crate) fn execute(
    worker: Worker<'_>,
    request: AuthorityRequest,
    keyring: &Keyring,
) -> Result<Answer> {
    if request.version != versions::CLUSTER_PROTOCOL {
        return Err(denied());
    }

    let now = worker.now.wall;
    let session = request.session;
    worker.execute(session, |store, report| {
        if !report.has(Capability::RestrictedEgress) {
            return Err(denied());
        }

        Ok(store.answer_egress(session.node, request.question, keyring, now)?)
    })
}

#[cfg(test)]
mod tests;
