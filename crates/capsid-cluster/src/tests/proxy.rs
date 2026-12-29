use capsid_authority::Authority;
use capsid_cluster_protocol::{AsNode, IdentityQuery, TokenRequest};
use capsid_core::{Category, testing::Result};
use capsid_host::{StateRoot, testing::free_address};
use capsid_identity::{ControlTransport, SubjectName, private_read};
use capsid_membership as membership;
use capsid_model::{
    NodeId,
    cluster::{Endpoint, Role},
};

use crate::Service;

fn endpoint() -> Result<Endpoint> {
    Ok(Endpoint::try_from(free_address()?)?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_proxy_credentials_enroll_renew_and_revoke_without_worker_privileges() -> Result {
    let root = tempfile::tempdir()?;
    let state_root = StateRoot::new(root.path());
    let service = Service::new(
        state_root.clone(),
        Authority::isolated(&state_root.controller_db())?,
    );
    let info = service
        .initialize(NodeId::new(), endpoint()?, ControlTransport::Tcp)
        .await?;
    let grant = service
        .token(TokenRequest::new(Role::Proxy, 900_000))
        .await?;
    let file = root.path().join("proxy-grant.json");
    capsid_host::atomic_json(&file, &grant)?;
    let state = StateRoot::new(root.path().join("proxy"));
    let wrong = StateRoot::new(root.path().join("wrong"));
    assert!(
        capsid_membership::join(&wrong, private_read(&file)?, None, Role::Worker)
            .await
            .is_err()
    );
    assert!(!wrong.exists());
    let first = capsid_membership::join(&state, private_read(&file)?, None, Role::Proxy).await?;
    assert_eq!(first.role, Role::Proxy);
    assert_eq!(
        capsid_membership::join(&state, private_read(&file)?, None, Role::Proxy)
            .await?
            .certificate_sha256,
        first.certificate_sha256
    );
    assert_eq!(
        capsid_membership::probe(&state, Role::Proxy).await?.node,
        first.node
    );
    assert!(
        capsid_membership::probe(&state, Role::Worker)
            .await
            .is_err()
    );
    assert!(
        capsid_membership::renew(&state, Role::Worker)
            .await
            .is_err()
    );
    let before = membership::load_membership(&state, Role::Proxy)?;
    let der = capsid_identity::certificates(&before.certificate.certificate)?;
    let parsed = capsid_identity::inspect(der[0].as_ref())?;
    assert!(parsed.client_auth && parsed.server_auth);
    assert_eq!(
        parsed.names,
        [
            SubjectName::Uri(format!("spiffe://capsid/{}/proxy/{}", info.id, first.node)),
            SubjectName::Dns(capsid_identity::proxy_name(first.node)),
        ]
    );
    let denied = capsid_cluster_protocol::call(
        &state_root,
        &info,
        Some(before.credentials()),
        &AsNode {
            role: Role::Worker,
            request: &IdentityQuery,
        },
    )
    .await
    .err()
    .ok_or("proxy authenticated as worker")?;
    assert_eq!(denied.category(), Category::PermissionDenied);
    let second = capsid_membership::renew(&state, Role::Proxy).await?;
    assert_eq!(second.node, first.node);
    assert_eq!(second.role, Role::Proxy);
    assert_ne!(second.certificate_sha256, first.certificate_sha256);
    let after = membership::load_membership(&state, Role::Proxy)?;
    assert_ne!(before.key, after.key);
    service.revoke(first.node).await?;
    assert!(capsid_membership::probe(&state, Role::Proxy).await.is_err());
    assert!(capsid_membership::renew(&state, Role::Proxy).await.is_err());
    assert!(
        capsid_membership::join(&state, private_read(&file)?, None, Role::Proxy)
            .await
            .is_err()
    );
    service.shutdown().await;
    Ok(())
}
