use std::fs;

use cell_host::StateLayout;
use cell_model::{
    Category, NodeId, RequestId,
    cluster::{Endpoint, Role},
    time::UnixMillis,
};
use cell_protocol::encoding;
use cell_store::WorkerJournal;
use rcgen::KeyPair;

use crate::{
    cluster::{
        self, Certificate, ControlTransport, Enrollment, Identity, MemberInfo, Renewal, Service,
        digest, membership,
        pki::{self, Credentials},
        private_read,
        registry::Registry,
        transport::{self, Route},
    },
    testing::{Result, free_address},
};

fn endpoint() -> Result<Endpoint> {
    Ok(Endpoint::try_from(free_address()?)?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_proxy_credentials_enroll_renew_and_revoke_without_worker_privileges() -> Result {
    let root = tempfile::tempdir()?;
    let service = Service::new(root.path().to_owned());
    let info = service
        .initialize(NodeId::new(), endpoint()?, ControlTransport::Tcp)
        .await?;
    let grant = service.token(Role::Proxy, 900).await?;
    let file = root.path().join("proxy-grant.json");
    cell_host::atomic_json(&file, &grant)?;
    let state = root.path().join("proxy");
    let wrong = root.path().join("wrong");
    assert!(
        cluster::join(&wrong, &file, None, Role::Worker)
            .await
            .is_err()
    );
    assert!(!wrong.exists());
    let first = cluster::join(&state, &file, None, Role::Proxy).await?;
    assert_eq!(first.role, Role::Proxy);
    assert_eq!(
        cluster::join(&state, &file, None, Role::Proxy)
            .await?
            .certificate_sha256,
        first.certificate_sha256
    );
    assert_eq!(cluster::probe(&state, Role::Proxy).await?.node, first.node);
    assert!(cluster::probe(&state, Role::Worker).await.is_err());
    assert!(cluster::renew(&state, Role::Worker).await.is_err());
    let before = membership::load_membership(&state, Role::Proxy)?;
    let der = pki::certificates(&before.certificate.certificate)?;
    let (_, parsed) =
        x509_parser::parse_x509_certificate(der[0].as_ref()).map_err(|_| "bad certificate")?;
    let usage = parsed
        .extended_key_usage()?
        .ok_or("missing extended usage")?;
    assert!(usage.value.client_auth && usage.value.server_auth);
    let names = parsed
        .subject_alternative_name()?
        .ok_or("missing relay name")?;
    assert_eq!(
        names.value.general_names,
        [
            x509_parser::extensions::GeneralName::URI(&format!(
                "spiffe://cell/{}/proxy/{}",
                info.id, first.node
            )),
            x509_parser::extensions::GeneralName::DNSName(&pki::proxy_name(first.node)),
        ]
    );
    let denied = transport::request::<MemberInfo>(
        &info,
        Some(before.credentials()),
        Route::Identity(Role::Worker),
        &(),
    )
    .await
    .err()
    .ok_or("proxy authenticated as worker")?;
    assert_eq!(denied.category(), Category::PermissionDenied);
    let second = cluster::renew(&state, Role::Proxy).await?;
    assert_eq!(second.node, first.node);
    assert_eq!(second.role, Role::Proxy);
    assert_ne!(second.certificate_sha256, first.certificate_sha256);
    let after = membership::load_membership(&state, Role::Proxy)?;
    assert_ne!(before.key, after.key);
    service.revoke(first.node).await?;
    assert!(cluster::probe(&state, Role::Proxy).await.is_err());
    assert!(cluster::renew(&state, Role::Proxy).await.is_err());
    assert!(
        cluster::join(&state, &file, None, Role::Proxy)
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
    let service = Service::new(root.path().to_owned());
    let info = service
        .initialize(NodeId::new(), endpoint()?, ControlTransport::Tcp)
        .await?;
    let grant = service.token(Role::Proxy, 900).await?;
    let file = root.path().join("grant.json");
    cell_host::atomic_json(&file, &grant)?;
    let state = root.path().join("proxy");
    cell_host::private_directory(&state)?;
    let mut journal = WorkerJournal::open(&state.worker_db())?;
    let node = journal.node_id()?;
    journal.join_cluster(
        info.id,
        &digest(info.ca_certificate.as_bytes()),
        Role::Proxy,
    )?;
    drop(journal);
    let key = KeyPair::generate()?;
    let csr = pki::csr(&key)?;
    cell_host::atomic_json(
        &state.enrollment_pending(),
        &serde_json::json!({
            "grant": grant,
            "node": node,
            "key": key.serialize_pem(),
            "csr": encoding::serialize(&csr, serde_json::value::Serializer)?,
        }),
    )?;
    let enrollment = Enrollment {
        cluster: info.id,
        node,
        role: Role::Proxy,
        token: grant.token,
        csr,
    };
    let accepted: Certificate = transport::request(&info, None, Route::Enroll, &enrollment).await?;
    assert!(!state.membership().exists());
    assert_eq!(
        cluster::join(&state, &file, None, Role::Proxy)
            .await?
            .certificate_sha256,
        accepted.member.certificate_sha256
    );
    let new_key = KeyPair::generate()?;
    let renewal = Renewal {
        request_id: RequestId::new(),
        csr: pki::csr(&new_key)?,
    };
    cell_host::atomic_json(
        &state.renewal_pending(),
        &serde_json::json!({"request":renewal,"key":new_key.serialize_pem()}),
    )?;
    let accepted: Certificate = transport::request(
        &info,
        Some(Credentials {
            certificate: &accepted.certificate,
            key: &key.serialize_pem(),
        }),
        Route::Renew(Role::Proxy),
        &renewal,
    )
    .await?;
    assert_eq!(
        cluster::renew(&state, Role::Proxy)
            .await?
            .certificate_sha256,
        accepted.member.certificate_sha256
    );
    let retained = membership::load_membership(&state, Role::Proxy)?;
    assert_eq!(retained.key, new_key.serialize_pem());
    assert!(!state.enrollment_pending().exists());
    assert!(!state.renewal_pending().exists());
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_proxy_role_survives_missing_and_forged_membership_without_consuming_worker_credentials()
-> Result {
    let root = tempfile::tempdir()?;
    let service = Service::new(root.path().to_owned());
    service
        .initialize(NodeId::new(), endpoint()?, ControlTransport::Tcp)
        .await?;
    let proxy_grant = service.token(Role::Proxy, 900).await?;
    let worker_grant = service.token(Role::Worker, 900).await?;
    let proxy_file = root.path().join("proxy.json");
    let worker_file = root.path().join("worker.json");
    cell_host::atomic_json(&proxy_file, &proxy_grant)?;
    cell_host::atomic_json(&worker_file, &worker_grant)?;
    let state = root.path().join("proxy");
    let first = cluster::join(&state, &proxy_file, None, Role::Proxy).await?;
    let mut member: serde_json::Value = private_read(&state.membership())?;
    member["certificate"]["member"]["role"] = serde_json::json!("worker");
    cell_host::atomic_json(&state.membership(), &member)?;
    assert!(cluster::probe(&state, Role::Worker).await.is_err());
    fs::remove_file(state.membership())?;
    assert!(
        cluster::join(&state, &worker_file, None, Role::Worker)
            .await
            .is_err()
    );
    assert!(
        cluster::join(&root.path().join("wrong"), &worker_file, None, Role::Proxy)
            .await
            .is_err()
    );
    assert!(!root.path().join("wrong").exists());
    let worker_member = cluster::join(
        &root.path().join("worker"),
        &worker_file,
        None,
        Role::Worker,
    )
    .await?;
    assert_ne!(worker_member.node, first.node);
    assert_eq!(worker_member.role, Role::Worker);
    let identity = Identity::load(root.path())?;
    assert_eq!(
        Registry::open(root.path(), identity.clone())?
            .authenticate(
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
