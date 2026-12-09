use std::time::Duration;

use capsid_cluster_protocol::{AsNode, Enrollment, IdentityQuery, Renewal};
use capsid_core::files;
use capsid_host::StateRoot;
use capsid_identity::{Certificate, SigningRequest};
use capsid_membership::{join, probe, renew};
use capsid_model::time::UnixMillis;
use capsid_protocol::ContentDigest;

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_lost_enrollment_and_renewal_responses_recover_the_original_certificates() -> Result {
    let root = tempfile::tempdir()?;
    let service = Service::new(
        StateRoot::new(root.path()),
        Authority::isolated(&StateRoot::new(root.path()).controller_db())?,
    );
    let info = service
        .initialize(NodeId::new(), endpoint()?, ControlTransport::Tcp)
        .await?;
    let grant = service.token(Role::Worker, 900).await?;
    let grant_path = root.path().join("grant.json");
    capsid_host::atomic_json(&grant_path, &grant)?;
    let state = StateRoot::new(root.path().join("worker"));
    files::private_directory(&state)?;
    let mut journal = WorkerJournal::open(&state.worker_db())?;
    let node = journal.node_id()?;
    journal.join_cluster(
        info.id,
        &ContentDigest::of(info.ca_certificate.as_bytes()),
        Role::Worker,
    )?;
    drop(journal);
    let key = SigningRequest::generate()?;
    let csr = key.csr;
    capsid_host::atomic_json(
        &state.enrollment_pending(),
        &serde_json::json!({
            "grant": grant,
            "node": node,
            "key": key.key,
            "csr": encoding::serialize(&csr, serde_json::value::Serializer)?,
        }),
    )?;
    let request = Enrollment {
        cluster: info.id,
        node,
        role: Role::Worker,
        token: grant.token.clone(),
        csr,
    };
    let accepted: Certificate =
        capsid_cluster_protocol::call(&StateRoot::new(root.path()), &info, None, &request).await?;
    assert!(!state.membership().exists());
    let recovered = join(&state, &grant_path, None, Role::Worker).await?;
    assert_eq!(
        recovered.certificate_sha256,
        accepted.member.certificate_sha256
    );
    let new_key = SigningRequest::generate()?;
    let request = Renewal {
        request_id: RequestId::new(),
        csr: new_key.csr,
    };
    capsid_host::atomic_json(
        &state.renewal_pending(),
        &serde_json::json!({"request":request,"key":new_key.key}),
    )?;
    let accepted: Certificate = capsid_cluster_protocol::call(
        &StateRoot::new(root.path()),
        &info,
        Some(Credentials {
            certificate: &accepted.certificate,
            key: &key.key,
        }),
        &AsNode {
            role: Role::Worker,
            request: &request,
        },
    )
    .await?;
    let recovered = renew(&state, Role::Worker).await?;
    assert_eq!(
        recovered.certificate_sha256,
        accepted.member.certificate_sha256
    );
    assert!(!state.enrollment_pending().exists());
    assert!(!state.renewal_pending().exists());
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_copied_credentials_cannot_replace_another_workers_journal_identity() -> Result {
    let root = tempfile::tempdir()?;
    let service = Service::new(
        StateRoot::new(root.path()),
        Authority::isolated(&StateRoot::new(root.path()).controller_db())?,
    );
    service
        .initialize(NodeId::new(), endpoint()?, ControlTransport::Tcp)
        .await?;
    for name in ["first", "second"] {
        let grant = service.token(Role::Worker, 900).await?;
        let path = root.path().join(format!("{name}.json"));
        capsid_host::atomic_json(&path, &grant)?;
        join(
            &StateRoot::new(root.path().join(name)),
            &path,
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
fn test_worker_binding_survives_credential_loss_and_cannot_change_cluster_or_become_standalone()
-> Result {
    let root = tempfile::tempdir()?;
    let mut journal = WorkerJournal::open(&StateRoot::new(root.path()).worker_db())?;
    let cluster = ClusterId::new();
    let ca = ContentDigest::of(b"test CA");
    journal.join_cluster(cluster, &ca, Role::Worker)?;
    journal.join_cluster(cluster, &ca, Role::Worker)?;
    let controller_root = tempfile::tempdir()?;
    let controller = ControllerStore::open(&Authority::isolated(
        &StateRoot::new(controller_root.path()).controller_db(),
    )?)?;
    assert!(
        journal
            .bind_authority(&controller.authority_epoch()?)
            .is_err()
    );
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
    drop(journal);
    assert!(check_standalone(&StateRoot::new(root.path())).is_err());
    assert!(!StateRoot::new(root.path()).controller_db().exists());
    for damage in ["DELETE FROM node_cluster", "DROP TABLE node_cluster"] {
        let temp = tempfile::tempdir()?;
        drop(WorkerJournal::open(
            &StateRoot::new(temp.path()).worker_db(),
        )?);
        let connection = rusqlite::Connection::open(StateRoot::new(temp.path()).worker_db())?;
        connection.execute_batch(damage)?;
        assert!(check_standalone(&StateRoot::new(temp.path())).is_err());
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_real_tls_enrollment_rotation_controller_restart_and_revocation() -> Result {
    let root = tempfile::tempdir()?;
    let service = Service::new(
        StateRoot::new(root.path()),
        Authority::isolated(&StateRoot::new(root.path()).controller_db())?,
    );
    let controller = NodeId::new();
    let address = endpoint()?;
    let info = service
        .initialize(controller, address, ControlTransport::Tcp)
        .await?;
    let grant = service.token(Role::Worker, 900).await?;
    let grant_path = root.path().join("grant.json");
    capsid_host::atomic_json(&grant_path, &grant)?;
    let state = StateRoot::new(root.path().join("worker"));
    let member = join(&state, &grant_path, None, Role::Worker).await?;
    assert_eq!(
        join(&state, &grant_path, None, Role::Worker)
            .await?
            .certificate_sha256,
        member.certificate_sha256
    );
    assert_eq!(probe(&state, Role::Worker).await?.node, member.node);
    assert!(
        capsid_cluster_protocol::call(
            &StateRoot::new(root.path()),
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
            &StateRoot::new(root.path()),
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
    let restarted = Service::new(StateRoot::new(root.path()), service.authority().clone());
    restarted.resume(controller).await?;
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

#[tokio::test]
async fn test_invalid_cluster_trust_rejects_before_creating_enrollment_state() -> Result {
    let temporary = tempfile::tempdir()?;
    let initial = bootstrap(NodeId::new(), endpoint()?)?;
    for missing_peer in [false, true] {
        let mut info = initial.info.clone();
        if missing_peer {
            info.control_transport = ControlTransport::Libp2p;
        } else {
            info.version = versions::STATE_RECORD + 1;
        }
        let file = temporary.path().join("grant.json");
        capsid_host::atomic_json(
            &file,
            &Grant {
                cluster: info,
                role: Role::Worker,
                expires_at: UnixMillis::now() + Duration::from_secs(900),
                token: "invalid-trust-never-dispatched".into(),
            },
        )?;
        let root = StateRoot::new(temporary.path().join("worker"));
        let result = join(&root, &file, None, Role::Worker).await;
        assert_eq!(
            result.err().map(|e| e.category()),
            Some(Category::InvalidInput)
        );
        assert!(!root.exists());
    }
    Ok(())
}

#[tokio::test]
async fn test_missing_enrollment_file_does_not_create_node_state() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = StateRoot::new(temporary.path().join("worker"));
    let result = join(
        &root,
        &temporary.path().join("missing.json"),
        None,
        Role::Worker,
    )
    .await;
    assert_eq!(
        result.err().map(|error| error.category()),
        Some(Category::NotFound)
    );
    assert!(!root.exists());
    Ok(())
}
