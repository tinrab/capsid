use std::fs;

use capsid_authority::Authority;
use capsid_cluster_protocol::{AsNode, Enrollment, IdentityQuery, Renewal, TokenRequest};
use capsid_cluster_registry::Registry;
use capsid_core::{Category, encoding, files, testing::Result};
use capsid_host::{StateRoot, testing::free_address};
use capsid_identity::{
    Certificate, ControlTransport, Credentials, Identity, SigningRequest, SubjectName, private_read,
};
use capsid_membership as membership;
use capsid_model::{
    NodeId, RequestId,
    cluster::{Endpoint, Role},
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use capsid_worker_journal::WorkerJournal;
use serde_json::value;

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_proxy_lost_enrollment_and_renewal_replies_resume_the_original_keys_and_receipts()
-> Result {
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
    let file = root.path().join("grant.json");
    capsid_host::atomic_json(&file, &grant)?;
    let state = StateRoot::new(root.path().join("proxy"));
    files::private_directory(&state)?;
    let mut journal = WorkerJournal::open(&state.worker_db())?;
    let node = journal.node_id()?;
    journal.join_cluster(
        info.id,
        &ContentDigest::of(info.ca_certificate.as_bytes()),
        Role::Proxy,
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
            "csr": encoding::serialize(&csr, value::Serializer)?,
        }),
    )?;
    let enrollment = Enrollment {
        cluster: info.id,
        node,
        role: Role::Proxy,
        token: grant.token,
        csr,
    };
    let accepted: Certificate =
        capsid_cluster_protocol::call(&state_root, &info, None, &enrollment).await?;
    assert!(!state.membership().exists());
    assert_eq!(
        capsid_membership::join(&state, private_read(&file)?, None, Role::Proxy)
            .await?
            .certificate_sha256,
        accepted.member.certificate_sha256
    );
    let new_key = SigningRequest::generate()?;
    let renewal = Renewal {
        request_id: RequestId::new(),
        csr: new_key.csr,
    };
    capsid_host::atomic_json(
        &state.renewal_pending(),
        &serde_json::json!({"request":renewal,"key":new_key.key}),
    )?;
    let accepted: Certificate = capsid_cluster_protocol::call(
        &state_root,
        &info,
        Some(Credentials {
            certificate: &accepted.certificate,
            key: &key.key,
        }),
        &AsNode {
            role: Role::Proxy,
            request: &renewal,
        },
    )
    .await?;
    assert_eq!(
        capsid_membership::renew(&state, Role::Proxy)
            .await?
            .certificate_sha256,
        accepted.member.certificate_sha256
    );
    let retained = membership::load_membership(&state, Role::Proxy)?;
    assert_eq!(retained.key, new_key.key);
    assert!(!state.enrollment_pending().exists());
    assert!(!state.renewal_pending().exists());
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_proxy_role_survives_missing_and_forged_membership_without_consuming_worker_credentials()
-> Result {
    let root = tempfile::tempdir()?;
    let state_root = StateRoot::new(root.path());
    let service = Service::new(
        state_root.clone(),
        Authority::isolated(&state_root.controller_db())?,
    );
    service
        .initialize(NodeId::new(), endpoint()?, ControlTransport::Tcp)
        .await?;
    let proxy_grant = service
        .token(TokenRequest::new(Role::Proxy, 900_000))
        .await?;
    let worker_grant = service
        .token(TokenRequest::new(Role::Worker, 900_000))
        .await?;
    let proxy_file = root.path().join("proxy.json");
    let worker_file = root.path().join("worker.json");
    capsid_host::atomic_json(&proxy_file, &proxy_grant)?;
    capsid_host::atomic_json(&worker_file, &worker_grant)?;
    let state = StateRoot::new(root.path().join("proxy"));
    let first =
        capsid_membership::join(&state, private_read(&proxy_file)?, None, Role::Proxy).await?;
    let mut member: serde_json::Value = private_read(&state.membership())?;
    member["certificate"]["member"]["role"] = serde_json::json!("worker");
    capsid_host::atomic_json(&state.membership(), &member)?;
    assert!(
        capsid_membership::probe(&state, Role::Worker)
            .await
            .is_err()
    );
    fs::remove_file(state.membership())?;
    assert!(
        capsid_membership::join(&state, private_read(&worker_file)?, None, Role::Worker)
            .await
            .is_err()
    );
    assert!(
        capsid_membership::join(
            &StateRoot::new(root.path().join("wrong")),
            private_read(&worker_file)?,
            None,
            Role::Proxy
        )
        .await
        .is_err()
    );
    assert!(!root.path().join("wrong").exists());
    let worker_member = capsid_membership::join(
        &StateRoot::new(root.path().join("worker")),
        private_read(&worker_file)?,
        None,
        Role::Worker,
    )
    .await?;
    assert_ne!(worker_member.node, first.node);
    assert_eq!(worker_member.role, Role::Worker);
    let identity = Identity::load(&state_root)?;
    assert_eq!(
        Registry::open(service.authority(), identity.clone())?
            .authorize(
                &worker_member.certificate_sha256,
                UnixMillis::now(),
                Role::Worker
            )?
            .node,
        worker_member.node
    );
    service.shutdown().await;
    Ok(())
}
