use capsid_cluster_protocol::{AsNode, IdentityQuery, TokenRequest};
use capsid_host::StateRoot;
use capsid_membership::{join, probe, renew};
use capsid_protocol::ContentDigest;

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_copied_credentials_cannot_replace_another_workers_journal_identity() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let service = Service::new(state.clone(), Authority::isolated(&state.controller_db())?);
    service
        .initialize(NodeId::new(), endpoint()?, ControlTransport::Tcp)
        .await?;
    for name in ["first", "second"] {
        let grant = service
            .token(TokenRequest::new(Role::Worker, 900_000))
            .await?;
        join(
            &StateRoot::new(root.path().join(name)),
            grant,
            None,
            Role::Worker,
        )
        .await?;
    }
    let original: serde_json::Value = private_read(&root.path().join("first/membership.json"))?;
    capsid_host::atomic_json(&root.path().join("second/membership.json"), &original)?;
    assert!(
        probe(&StateRoot::new(root.path().join("second")), Role::Worker)
            .await
            .is_err()
    );
    assert!(
        renew(&StateRoot::new(root.path().join("second")), Role::Worker)
            .await
            .is_err()
    );
    service.shutdown().await;
    Ok(())
}

#[test]
fn test_a_worker_journal_never_changes_its_cluster() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let mut journal = WorkerJournal::open(&state.worker_db())?;
    let cluster = ClusterId::new();
    let ca = ContentDigest::of(b"test CA");
    journal.join_cluster(cluster, &ca, Role::Worker)?;
    journal.join_cluster(cluster, &ca, Role::Worker)?;
    assert!(
        journal
            .join_cluster(ClusterId::new(), &ca, Role::Worker)
            .is_err()
    );
    assert!(
        journal
            .join_cluster(cluster, &ContentDigest::of(b"different CA"), Role::Worker)
            .is_err()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_real_tls_enrollment_rotation_controller_restart_and_revocation() -> Result {
    let root = tempfile::tempdir()?;
    let state_root = StateRoot::new(root.path());
    let service = Service::new(
        state_root.clone(),
        Authority::isolated(&state_root.controller_db())?,
    );
    let controller = NodeId::new();
    let address = endpoint()?;
    let info = service
        .initialize(controller, address, ControlTransport::Tcp)
        .await?;
    let grant = service
        .token(TokenRequest::new(Role::Worker, 900_000))
        .await?;
    let grant_path = root.path().join("grant.json");
    capsid_host::atomic_json(&grant_path, &grant)?;
    let state = StateRoot::new(root.path().join("worker"));
    let member = join(&state, private_read(&grant_path)?, None, Role::Worker).await?;
    assert_eq!(
        join(&state, private_read(&grant_path)?, None, Role::Worker)
            .await?
            .certificate_sha256,
        member.certificate_sha256
    );
    assert_eq!(probe(&state, Role::Worker).await?.node, member.node);
    assert!(
        capsid_cluster_protocol::call(
            &state_root,
            &info,
            None,
            &AsNode {
                role: Role::Worker,
                request: &IdentityQuery
            }
        )
        .await
        .is_err()
    );
    let mut wrong = info.clone();
    wrong.ca_certificate = bootstrap(NodeId::new(), address)?.info.ca_certificate;
    assert!(
        capsid_cluster_protocol::call(
            &state_root,
            &wrong,
            None,
            &AsNode {
                role: Role::Worker,
                request: &IdentityQuery
            }
        )
        .await
        .is_err()
    );
    let rotated = renew(&state, Role::Worker).await?;
    assert_eq!(rotated.node, member.node);
    assert_ne!(rotated.certificate_sha256, member.certificate_sha256);
    service.shutdown().await;
    let restarted = Service::new(state_root.clone(), service.authority().clone());
    restarted.start(controller).await?;
    assert_eq!(
        probe(&state, Role::Worker).await?.certificate_sha256,
        rotated.certificate_sha256
    );
    restarted.revoke(member.node).await?;
    assert!(probe(&state, Role::Worker).await.is_err());
    assert!(renew(&state, Role::Worker).await.is_err());
    restarted.shutdown().await;
    Ok(())
}
