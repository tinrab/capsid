use std::time::Duration;

use capsid_cluster_protocol::Binding;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_identity::PeerDigest;
use capsid_model::{NodeId, cluster::Role};
use capsid_p2p::PeerId;
use tokio::time;

use crate::{
    load_membership,
    peers::{current_binding, local_binding},
};

const AUTHORITY_INTERVAL: Duration = Duration::from_secs(2);

const AUTHORITY_TIMEOUT: Duration = Duration::from_secs(2);

struct Authority {
    local_generation: u64,

    remote: Option<Binding>,
}

pub async fn with_authority<F: Future<Output = Result<()>>>(
    root: &StateRoot,
    role: Role,
    peer: PeerId,
    serve: impl FnOnce(Origin) -> F,
) -> Result<()> {
    let authority = authorize(root, role, peer).await?;
    let serving = serve(Origin(authority.remote.clone()));
    let checking = async {
        loop {
            time::sleep(AUTHORITY_INTERVAL).await;
            let current = authorize(root, role, peer).await?;
            if authority.local_generation != current.local_generation
                || authority.remote.as_ref().map(|b| b.generation)
                    != current.remote.as_ref().map(|b| b.generation)
            {
                return Err(Error::denied("node peer authority changed"));
            }
        }
    };
    tokio::select! { result = serving => result, result = checking => result }
}

async fn authorize(root: &StateRoot, role: Role, remote: PeerId) -> Result<Authority> {
    let member = load_membership(root, role)?;
    capsid_host::with_deadline(AUTHORITY_TIMEOUT, "peer authority check", async {
        let local = local_binding(root, &member).await?;
        let remote = if member.cluster.libp2p == Some(remote) {
            None
        } else {
            Some(current_binding(root, &member, remote).await?)
        };
        Ok(Authority {
            local_generation: local.generation,
            remote,
        })
    })
    .await?
}

pub struct Origin(pub(crate) Option<Binding>);

impl Origin {
    pub fn worker(&self, fingerprint: &PeerDigest) -> Result<()> {
        self.member(Role::Worker, None, Some(fingerprint))
    }

    pub fn proxy(&self, node: Option<NodeId>) -> Result<()> {
        self.member(Role::Proxy, node, None)
    }

    pub fn controller(&self) -> Result<()> {
        if self.0.is_some() {
            return Err(Error::denied(
                "inner credential differs from the authenticated data peer",
            ));
        }
        Ok(())
    }

    fn member(
        &self,
        role: Role,
        node: Option<NodeId>,
        fingerprint: Option<&PeerDigest>,
    ) -> Result<()> {
        if let Some(binding) = &self.0
            && (binding.role != role
                || node.is_some_and(|node| node != binding.node)
                || fingerprint.is_some_and(|value| *value != binding.certificate_sha256))
        {
            return Err(Error::denied(
                "inner credential differs from the authenticated data peer",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::{Category, testing::Result as TestResult};
    use capsid_model::{ClusterId, time::UnixMillis, versions};

    use super::*;

    fn member(role: Role) -> Origin {
        Origin(Some(Binding {
            version: versions::STATE_RECORD,
            cluster: ClusterId::new(),
            node: NodeId::new(),
            role,
            peer: PeerId::random(),
            certificate_sha256: PeerDigest::of(b"a"),
            expires_at: UnixMillis::MAX,
            generation: 1,
            revoked: false,
        }))
    }

    #[test]
    fn test_worker_transport_cannot_substitute_another_valid_inner_identity() -> TestResult {
        let origin = member(Role::Worker);
        origin.worker(&PeerDigest::of(b"a"))?;
        assert_eq!(
            origin
                .worker(&PeerDigest::of(b"b"))
                .err()
                .map(|e| e.category()),
            Some(Category::PermissionDenied)
        );
        assert!(origin.proxy(None).is_err());
        assert!(origin.controller().is_err());
        Ok(())
    }

    #[test]
    fn test_proxy_transport_must_match_the_delegated_proxy_and_role() -> TestResult {
        let origin = member(Role::Proxy);
        let node = origin
            .0
            .as_ref()
            .ok_or_else(|| Error::internal("missing member"))?
            .node;
        origin.proxy(Some(node))?;
        origin.proxy(None)?;
        assert!(origin.proxy(Some(NodeId::new())).is_err());
        assert!(origin.worker(&PeerDigest::of(b"a")).is_err());
        assert!(origin.controller().is_err());
        Ok(())
    }

    #[test]
    fn test_pinned_controller_preserves_scoped_credential_bridging() -> TestResult {
        let origin = Origin(None);
        origin.controller()?;
        origin.worker(&PeerDigest::of(b"a"))?;
        origin.proxy(Some(NodeId::new()))?;
        Ok(())
    }
}
