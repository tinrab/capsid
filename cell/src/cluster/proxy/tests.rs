use super::*;
use crate::cluster::{
    Certificate, Enrollment, Renewal, Service, digest, now, pki, private_read, registry::Registry,
    transport,
};
use crate::domain::{NodeId, RequestId};
use crate::store::WorkerJournal;
use axum::http::Method;
use rcgen::KeyPair;

type Result = std::result::Result<(), Box<dyn std::error::Error>>;

fn endpoint() -> io::Result<crate::cluster::Endpoint> {
    std::net::TcpListener::bind("127.0.0.1:0")?
        .local_addr()?
        .try_into()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proxy_credentials_enroll_renew_and_revoke_without_worker_privileges() -> Result {
    let root = tempfile::tempdir()?;
    let service = Service::default();
    let info = service
        .initialize(
            root.path(),
            NodeId::new(),
            endpoint()?,
            crate::cluster::ControlTransport::Tcp,
        )
        .await?;
    let grant = service.token(root.path().into(), Role::Proxy, 900).await?;
    let file = root.path().join("proxy-grant.json");
    crate::host::atomic_json(&file, &grant)?;
    let state = root.path().join("proxy");
    let wrong = root.path().join("wrong");
    assert!(crate::cluster::join(&wrong, &file, None).await.is_err());
    assert!(!wrong.exists());
    let first = join(&state, &file, None).await?;
    assert_eq!(first.role, Role::Proxy);
    assert_eq!(
        join(&state, &file, None).await?.certificate_sha256,
        first.certificate_sha256
    );
    assert_eq!(probe(&state).await?.node, first.node);
    assert!(crate::cluster::probe(&state).await.is_err());
    assert!(crate::cluster::renew(&state).await.is_err());
    let before = worker::load_membership_as(&state, Role::Proxy)?;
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
        Some((&before.certificate.certificate, &before.key)),
        Method::GET,
        "/worker/v1/identity",
        &(),
    )
    .await
    .err()
    .ok_or("proxy authenticated as worker")?;
    assert_eq!(denied.kind(), io::ErrorKind::PermissionDenied);
    let second = renew(&state).await?;
    assert_eq!(second.node, first.node);
    assert_eq!(second.role, Role::Proxy);
    assert_ne!(second.certificate_sha256, first.certificate_sha256);
    let after = worker::load_membership_as(&state, Role::Proxy)?;
    assert_ne!(before.key, after.key);
    service.revoke(root.path().into(), first.node).await?;
    assert!(probe(&state).await.is_err());
    assert!(renew(&state).await.is_err());
    assert!(join(&state, &file, None).await.is_err());
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proxy_lost_enrollment_and_renewal_replies_resume_the_original_keys_and_receipts() -> Result
{
    let root = tempfile::tempdir()?;
    let service = Service::default();
    let info = service
        .initialize(
            root.path(),
            NodeId::new(),
            endpoint()?,
            crate::cluster::ControlTransport::Tcp,
        )
        .await?;
    let grant = service.token(root.path().into(), Role::Proxy, 900).await?;
    let file = root.path().join("grant.json");
    crate::host::atomic_json(&file, &grant)?;
    let state = root.path().join("proxy");
    crate::supervisor::private_directory(&state)?;
    let mut journal = WorkerJournal::open(&state.join("worker.db"))?;
    let node = journal.node_id()?;
    journal.join_cluster(
        info.id,
        &digest(info.ca_certificate.as_bytes()),
        Role::Proxy,
    )?;
    drop(journal);
    let key = KeyPair::generate()?;
    let csr = pki::csr(&key)?;
    crate::host::atomic_json(
        &state.join("enrollment.pending.json"),
        &serde_json::json!({"grant":grant,"node":node,"key":key.serialize_pem(),"csr":csr}),
    )?;
    let enrollment = Enrollment {
        cluster: info.id,
        node,
        role: Role::Proxy,
        token: grant.token,
        csr,
    };
    let accepted: Certificate =
        transport::request(&info, None, Method::POST, "/cluster/v1/enroll", &enrollment).await?;
    assert!(!state.join("membership.json").exists());
    assert_eq!(
        join(&state, &file, None).await?.certificate_sha256,
        accepted.member.certificate_sha256
    );
    let new_key = KeyPair::generate()?;
    let renewal = Renewal {
        request_id: RequestId::new(),
        csr: pki::csr(&new_key)?,
    };
    crate::host::atomic_json(
        &state.join("renewal.pending.json"),
        &serde_json::json!({"request":renewal,"key":new_key.serialize_pem()}),
    )?;
    let accepted: Certificate = transport::request(
        &info,
        Some((&accepted.certificate, &key.serialize_pem())),
        Method::POST,
        "/proxy/v1/renew",
        &renewal,
    )
    .await?;
    assert_eq!(
        renew(&state).await?.certificate_sha256,
        accepted.member.certificate_sha256
    );
    let retained = worker::load_membership_as(&state, Role::Proxy)?;
    assert_eq!(retained.key, new_key.serialize_pem());
    assert!(!state.join("enrollment.pending.json").exists());
    assert!(!state.join("renewal.pending.json").exists());
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proxy_role_survives_missing_and_forged_membership_without_consuming_worker_credentials()
-> Result {
    let root = tempfile::tempdir()?;
    let service = Service::default();
    service
        .initialize(
            root.path(),
            NodeId::new(),
            endpoint()?,
            crate::cluster::ControlTransport::Tcp,
        )
        .await?;
    let proxy_grant = service.token(root.path().into(), Role::Proxy, 900).await?;
    let worker_grant = service.token(root.path().into(), Role::Worker, 900).await?;
    let proxy_file = root.path().join("proxy.json");
    let worker_file = root.path().join("worker.json");
    crate::host::atomic_json(&proxy_file, &proxy_grant)?;
    crate::host::atomic_json(&worker_file, &worker_grant)?;
    let state = root.path().join("proxy");
    let first = join(&state, &proxy_file, None).await?;
    let mut member: serde_json::Value = private_read(&state.join("membership.json"))?;
    member["certificate"]["member"]["role"] = serde_json::json!("worker");
    crate::host::atomic_json(&state.join("membership.json"), &member)?;
    assert!(crate::cluster::probe(&state).await.is_err());
    std::fs::remove_file(state.join("membership.json"))?;
    assert!(
        crate::cluster::join(&state, &worker_file, None)
            .await
            .is_err()
    );
    assert!(
        join(&root.path().join("wrong"), &worker_file, None)
            .await
            .is_err()
    );
    assert!(!root.path().join("wrong").exists());
    let worker_member =
        crate::cluster::join(&root.path().join("worker"), &worker_file, None).await?;
    assert_ne!(worker_member.node, first.node);
    assert_eq!(worker_member.role, Role::Worker);
    let identity = transport::identity(root.path())?;
    assert_eq!(
        Registry::open(&root.path().join("cluster"), &identity)?
            .authenticate(&worker_member.certificate_sha256, now()?)?
            .node,
        worker_member.node
    );
    service.shutdown().await;
    Ok(())
}
