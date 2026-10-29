//! Current enrollment authority leases for Cell role data streams.

use crate::cluster::{self, peers};
use cell_p2p::PeerId;
use std::{io, path::Path, time::Duration};

struct Authority {
    local_generation: u64,
    remote: Option<peers::Binding>,
}

pub(in crate::cluster) async fn with_authority<F: Future<Output = io::Result<()>>>(
    root: &Path,
    role: cluster::Role,
    peer: PeerId,
    serve: impl FnOnce(Origin) -> F,
) -> io::Result<()> {
    let authority = authorize(root, role, peer).await?;
    let serving = serve(Origin(authority.remote.clone()));
    let checking = async {
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let current = authorize(root, role, peer).await?;
            if authority.local_generation != current.local_generation
                || authority.remote.as_ref().map(|b| b.generation)
                    != current.remote.as_ref().map(|b| b.generation)
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "node peer authority changed",
                ));
            }
        }
    };
    tokio::select! { result = serving => result, result = checking => result }
}

async fn authorize(root: &Path, role: cluster::Role, remote: PeerId) -> io::Result<Authority> {
    let member = cluster::worker::load_membership_as(root, role)?;
    tokio::time::timeout(Duration::from_secs(2), async {
        let local = peers::local_binding(root, &member).await?;
        let remote = if member.cluster.libp2p == Some(remote) {
            None
        } else {
            Some(peers::current_binding(&member, remote).await?)
        };
        Ok(Authority {
            local_generation: local.generation,
            remote,
        })
    })
    .await
    .map_err(io::Error::other)?
}

/// The authenticated outer peer, captured before the inner TLS handshake.
/// Absence of a member binding here identifies the pinned controller.
pub(in crate::cluster) struct Origin(Option<peers::Binding>);

impl Origin {
    #[cfg(test)]
    pub(in crate::cluster) fn from_test_binding(binding: peers::Binding) -> Self {
        Self(Some(binding))
    }
    pub fn attachment(
        &self,
        certificate: &[u8],
    ) -> io::Result<(cluster::attachments::direct::Grant, i64)> {
        let (grant, expires) = cluster::attachments::direct::Grant::parse(certificate)?;
        self.proxy(Some(grant.proxy))?;
        Ok((grant, expires))
    }

    pub fn worker(&self, fingerprint: &str) -> io::Result<()> {
        self.member(cluster::Role::Worker, None, Some(fingerprint))
    }

    pub fn proxy(&self, node: Option<crate::domain::NodeId>) -> io::Result<()> {
        self.member(cluster::Role::Proxy, node, None)
    }

    pub fn controller(&self) -> io::Result<()> {
        if self.0.is_some() {
            return Err(denied());
        }
        Ok(())
    }

    fn member(
        &self,
        role: cluster::Role,
        node: Option<crate::domain::NodeId>,
        fingerprint: Option<&str>,
    ) -> io::Result<()> {
        if let Some(binding) = &self.0
            && (binding.role != role
                || node.is_some_and(|node| node != binding.node)
                || fingerprint.is_some_and(|value| value != binding.certificate_sha256))
        {
            return Err(denied());
        }
        Ok(())
    }
}

fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "inner credential differs from the authenticated data peer",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{ClusterId, NodeId};
    use crate::versions;

    fn member(role: cluster::Role) -> Origin {
        Origin(Some(peers::Binding {
            version: versions::STATE,
            cluster: ClusterId::new(),
            node: NodeId::new(),
            role,
            peer: PeerId::random(),
            certificate_sha256: "a".repeat(64),
            expires_at: i64::MAX,
            generation: 1,
            revoked: false,
        }))
    }

    #[test]
    fn test_worker_transport_cannot_substitute_another_valid_inner_identity() -> io::Result<()> {
        let origin = member(cluster::Role::Worker);
        origin.worker(&"a".repeat(64))?;
        assert_eq!(
            origin.worker(&"b".repeat(64)).err().map(|e| e.kind()),
            Some(io::ErrorKind::PermissionDenied)
        );
        assert!(origin.proxy(None).is_err());
        assert!(origin.controller().is_err());
        Ok(())
    }

    #[test]
    fn test_proxy_transport_must_match_the_delegated_proxy_and_role() -> io::Result<()> {
        let origin = member(cluster::Role::Proxy);
        let node = origin
            .0
            .as_ref()
            .ok_or_else(|| io::Error::other("missing member"))?
            .node;
        origin.proxy(Some(node))?;
        origin.proxy(None)?;
        assert!(origin.proxy(Some(NodeId::new())).is_err());
        assert!(origin.worker(&"a".repeat(64)).is_err());
        assert!(origin.controller().is_err());
        Ok(())
    }

    #[test]
    fn test_pinned_controller_preserves_scoped_credential_bridging() -> io::Result<()> {
        let origin = Origin(None);
        origin.controller()?;
        origin.worker(&"a".repeat(64))?;
        origin.proxy(Some(NodeId::new()))?;
        Ok(())
    }
}
