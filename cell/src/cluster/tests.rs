use super::*;
use crate::versions;
use rcgen::KeyPair;
use registry::Registry;

type Result = std::result::Result<(), Box<dyn std::error::Error>>;

#[test]
fn management_endpoints_require_explicit_private_addresses_and_ports() -> Result {
    for value in [
        "0.0.0.0:9000",
        "127.0.0.1:0",
        "1.1.1.1:443",
        "[::]:9000",
        "[2001:4860::1]:443",
    ] {
        assert!(value.parse::<Endpoint>().is_err(), "{value}");
    }
    for value in [
        "127.0.0.1:9000",
        "10.0.0.2:9000",
        "[::1]:9000",
        "[fd00::1]:9000",
    ] {
        value.parse::<Endpoint>()?;
    }
    Ok(())
}

#[test]
fn issuer_overrides_csr_privileges_and_expired_certificates_fail_crypto_verification() -> Result {
    use rustls::{pki_types::UnixTime, server::WebPkiClientVerifier};
    let identity = pki::bootstrap(NodeId::new(), endpoint()?)?;
    let node = NodeId::new();
    let key = KeyPair::generate()?;
    let mut parameters = rcgen::CertificateParams::default();
    parameters.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    parameters.key_usages = vec![rcgen::KeyUsagePurpose::KeyCertSign];
    parameters.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    parameters.subject_alt_names = vec![rcgen::SanType::URI(
        "spiffe://cell/attacker/controller/root".try_into()?,
    )];
    let csr = parameters.serialize_request(&key)?.der().to_vec();
    let certificate = pki::sign(&identity, node, Role::Worker, &csr, now()?)?;
    let der = pki::certificates(&certificate.certificate)?;
    let (_, parsed) = x509_parser::parse_x509_certificate(der[0].as_ref())
        .map_err(|_| "certificate parsing failed")?;
    assert!(!parsed.is_ca());
    let usage = parsed.extended_key_usage()?.ok_or("missing usage")?;
    assert!(usage.value.client_auth && usage.value.server_auth);
    let names = parsed
        .subject_alternative_name()?
        .ok_or("missing identity")?;
    assert_eq!(names.value.general_names.len(), 2);
    assert_eq!(
        names.value.general_names[1],
        x509_parser::extensions::GeneralName::DNSName(&pki::worker_name(node))
    );
    assert_eq!(
        names.value.general_names[0],
        x509_parser::extensions::GeneralName::URI(&format!(
            "spiffe://cell/{}/worker/{node}",
            identity.info.id
        ))
    );
    let mut roots = rustls::RootCertStore::empty();
    roots.add(pki::certificates(&identity.info.ca_certificate)?[0].clone())?;
    let verifier = WebPkiClientVerifier::builder_with_provider(
        std::sync::Arc::new(roots),
        std::sync::Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
    )
    .build()?;
    verifier.verify_client_cert(&der[0], &[], UnixTime::now())?;
    let expired = pki::sign(
        &identity,
        node,
        Role::Worker,
        &csr,
        now()? - 3 * CERT_SECONDS,
    )?;
    assert!(
        verifier
            .verify_client_cert(
                &pki::certificates(&expired.certificate)?[0],
                &[],
                UnixTime::now()
            )
            .is_err()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_enrollment_and_renewal_responses_recover_the_original_certificates() -> Result {
    use axum::http::Method;
    let root = tempfile::tempdir()?;
    let service = Service::default();
    let info = service
        .initialize(
            root.path(),
            NodeId::new(),
            endpoint()?,
            ControlTransport::Tcp,
        )
        .await?;
    let grant = service
        .token(root.path().to_owned(), Role::Worker, 900)
        .await?;
    let grant_path = root.path().join("grant.json");
    crate::host::atomic_json(&grant_path, &grant)?;
    let state = root.path().join("worker");
    crate::supervisor::private_directory(&state)?;
    let mut journal = crate::store::WorkerJournal::open(&state.join("worker.db"))?;
    let node = journal.node_id()?;
    journal.join_cluster(
        info.id,
        &digest(info.ca_certificate.as_bytes()),
        Role::Worker,
    )?;
    drop(journal);
    let key = KeyPair::generate()?;
    let csr = pki::csr(&key)?;
    crate::host::atomic_json(
        &state.join("enrollment.pending.json"),
        &serde_json::json!({"grant":grant,"node":node,"key":key.serialize_pem(),"csr":csr}),
    )?;
    let request = Enrollment {
        cluster: info.id,
        node,
        role: Role::Worker,
        token: grant.token.clone(),
        csr,
    };
    let accepted: Certificate =
        transport::request(&info, None, Method::POST, "/cluster/v1/enroll", &request).await?;
    assert!(!state.join("membership.json").exists());
    let recovered = join(&state, &grant_path, None).await?;
    assert_eq!(
        recovered.certificate_sha256,
        accepted.member.certificate_sha256
    );
    let new_key = KeyPair::generate()?;
    let request = Renewal {
        request_id: RequestId::new(),
        csr: pki::csr(&new_key)?,
    };
    crate::host::atomic_json(
        &state.join("renewal.pending.json"),
        &serde_json::json!({"request":request,"key":new_key.serialize_pem()}),
    )?;
    let accepted: Certificate = transport::request(
        &info,
        Some((&accepted.certificate, &key.serialize_pem())),
        Method::POST,
        "/worker/v1/renew",
        &request,
    )
    .await?;
    let recovered = renew(&state).await?;
    assert_eq!(
        recovered.certificate_sha256,
        accepted.member.certificate_sha256
    );
    assert!(!state.join("enrollment.pending.json").exists());
    assert!(!state.join("renewal.pending.json").exists());
    service.shutdown().await;
    Ok(())
}

fn endpoint() -> io::Result<Endpoint> {
    let socket = std::net::TcpListener::bind("127.0.0.1:0")?;
    socket.local_addr()?.try_into()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copied_credentials_cannot_replace_another_workers_journal_identity() -> Result {
    let root = tempfile::tempdir()?;
    let service = Service::default();
    service
        .initialize(
            root.path(),
            NodeId::new(),
            endpoint()?,
            ControlTransport::Tcp,
        )
        .await?;
    for name in ["first", "second"] {
        let grant = service
            .token(root.path().to_owned(), Role::Worker, 900)
            .await?;
        let path = root.path().join(format!("{name}.json"));
        crate::host::atomic_json(&path, &grant)?;
        join(&root.path().join(name), &path, None).await?;
    }
    let original: serde_json::Value = private_read(&root.path().join("first/membership.json"))?;
    crate::host::atomic_json(&root.path().join("second/membership.json"), &original)?;
    assert!(probe(&root.path().join("second")).await.is_err());
    assert!(renew(&root.path().join("second")).await.is_err());
    service.shutdown().await;
    Ok(())
}
fn enrollment(grant: &Grant, node: NodeId) -> io::Result<Enrollment> {
    Ok(Enrollment {
        cluster: grant.cluster.id,
        node,
        role: Role::Worker,
        token: grant.token.clone(),
        csr: pki::csr(&KeyPair::generate().map_err(io::Error::other)?)?,
    })
}

#[test]
fn bootstrap_retries_preserve_keys_rebuild_a_lost_registry_and_refuse_foreign_endpoints() -> Result
{
    let root = tempfile::tempdir()?;
    let node = NodeId::new();
    let address = endpoint()?;
    let first = initialize(root.path(), node, address, ControlTransport::Tcp)?;
    let second = initialize(root.path(), node, address, ControlTransport::Tcp)?;
    assert_eq!(first.info.id, second.info.id);
    assert_eq!(
        digest(first.ca_key.as_bytes()),
        digest(second.ca_key.as_bytes())
    );
    assert!(initialize(root.path(), NodeId::new(), address, ControlTransport::Tcp).is_err());
    assert!(initialize(root.path(), node, endpoint()?, ControlTransport::Tcp).is_err());
    // The registry is replicated through the controller log, so a lost copy
    // is rebuilt rather than refused.
    for suffix in ["", "-wal", "-shm"] {
        let _ = fs::remove_file(root.path().join(format!("controller.db.registry{suffix}")));
    }
    let rebuilt = initialize(root.path(), node, address, ControlTransport::Tcp)?;
    assert_eq!(rebuilt.info.id, first.info.id);
    Ok(())
}

#[test]
fn interrupted_bootstrap_resumes_a_staged_key_and_empty_registry() -> Result {
    let root = tempfile::tempdir()?;
    let directory = root.path().join("cluster");
    crate::supervisor::private_directory(&directory)?;
    let initial = pki::bootstrap(NodeId::new(), endpoint()?)?;
    crate::host::atomic_json(&directory.join("bootstrap.json"), &initial)?;
    File::create(directory.join("registry.db"))?;
    let resumed = initialize(
        root.path(),
        initial.info.controller_node,
        initial.info.endpoint,
        ControlTransport::Tcp,
    )?;
    assert_eq!(resumed.info.id, initial.info.id);
    assert_eq!(
        digest(resumed.ca_key.as_bytes()),
        digest(initial.ca_key.as_bytes())
    );
    assert!(!directory.join("bootstrap.json").exists());
    Registry::open(&directory, &resumed)?;
    Ok(())
}

#[test]
fn enrollment_is_role_scoped_expiring_single_use_and_replays_its_certificate() -> Result {
    let root = tempfile::tempdir()?;
    let identity = initialize(
        root.path(),
        NodeId::new(),
        endpoint()?,
        ControlTransport::Tcp,
    )?;
    let mut registry = Registry::open(&root.path().join("cluster"), &identity)?;
    let current = now()?;
    let grant = registry.token(Role::Worker, 60, current)?;
    let mut request = enrollment(&grant, NodeId::new())?;
    let accepted = registry.enroll(&request, current)?;
    assert_eq!(
        registry.enroll(&request, current + 120)?.certificate,
        accepted.certificate
    );
    assert_eq!(
        registry
            .authenticate(&accepted.member.certificate_sha256, current)?
            .node,
        request.node
    );
    request.node = NodeId::new();
    assert!(registry.enroll(&request, current).is_err());
    let proxy = registry.token(Role::Proxy, 60, current)?;
    assert!(
        registry
            .enroll(&enrollment(&proxy, NodeId::new())?, current)
            .is_err()
    );
    let expired = registry.token(Role::Worker, 1, current)?;
    assert!(
        registry
            .enroll(&enrollment(&expired, NodeId::new())?, current + 1)
            .is_err()
    );
    let unused = registry.token(Role::Worker, 60, current)?;
    assert!(
        registry
            .enroll(&enrollment(&unused, accepted.member.node)?, current)
            .is_err()
    );
    assert!(
        registry
            .enroll(&enrollment(&unused, NodeId::new())?, current)
            .is_ok()
    );
    Ok(())
}

#[test]
fn rejected_certificates_do_not_consume_tokens_or_leave_partial_node_ownership() -> Result {
    let root = tempfile::tempdir()?;
    let identity = initialize(
        root.path(),
        NodeId::new(),
        endpoint()?,
        ControlTransport::Tcp,
    )?;
    let directory = root.path().join("cluster");
    let mut registry = Registry::open(&directory, &identity)?;
    let current = now()?;
    let grant = registry.token(Role::Worker, 60, current)?;
    let request = enrollment(&grant, NodeId::new())?;
    let mut corrupt = enrollment(&grant, NodeId::new())?;
    *corrupt.csr.last_mut().ok_or("missing CSR")? ^= 1;
    assert!(registry.enroll(&corrupt, current).is_err());
    let connection = rusqlite::Connection::open(root.path().join("controller.db.registry"))?;
    connection.execute_batch("CREATE TRIGGER deny_acceptance BEFORE UPDATE ON tokens BEGIN SELECT RAISE(ABORT,'injected receipt failure'); END;")?;
    assert!(registry.enroll(&request, current).is_err());
    assert_eq!(
        connection.query_row(
            "SELECT count(*) FROM nodes WHERE role<>'controller'",
            [],
            |r| r.get::<_, u32>(0)
        )?,
        0
    );
    connection.execute_batch("DROP TRIGGER deny_acceptance")?;
    assert_eq!(
        registry.enroll(&request, current)?.member.node,
        request.node
    );
    Ok(())
}

#[test]
fn renewal_replays_the_same_certificate_and_revocation_denies_all_generations() -> Result {
    let root = tempfile::tempdir()?;
    let identity = initialize(
        root.path(),
        NodeId::new(),
        endpoint()?,
        ControlTransport::Tcp,
    )?;
    let mut registry = Registry::open(&root.path().join("cluster"), &identity)?;
    let current = now()?;
    let grant = registry.token(Role::Worker, 60, current)?;
    let request = enrollment(&grant, NodeId::new())?;
    let first = registry.enroll(&request, current)?;
    let mut renewal = Renewal {
        request_id: RequestId::new(),
        csr: pki::csr(&KeyPair::generate()?)?,
    };
    let second = registry.renew(&first.member.certificate_sha256, &renewal, current + 1)?;
    assert_ne!(
        second.member.certificate_sha256,
        first.member.certificate_sha256
    );
    assert_eq!(
        registry
            .renew(&first.member.certificate_sha256, &renewal, current + 2)?
            .certificate,
        second.certificate
    );
    renewal.csr = pki::csr(&KeyPair::generate()?)?;
    assert!(
        registry
            .renew(&first.member.certificate_sha256, &renewal, current + 2)
            .is_err()
    );
    registry.revoke(first.member.node)?;
    registry.revoke(first.member.node)?;
    for certificate in [first, second] {
        assert!(
            registry
                .authenticate(&certificate.member.certificate_sha256, current + 2)
                .is_err()
        );
        assert!(
            registry
                .renew(
                    &certificate.member.certificate_sha256,
                    &renewal,
                    current + 2
                )
                .is_err()
        );
    }
    assert!(registry.enroll(&request, current + 2).is_err());
    Ok(())
}

#[test]
fn worker_binding_survives_credential_loss_and_cannot_change_cluster_or_become_standalone() -> Result
{
    let root = tempfile::tempdir()?;
    let mut journal = crate::store::WorkerJournal::open(&root.path().join("worker.db"))?;
    let cluster = ClusterId::new();
    let ca = digest(b"test CA");
    journal.join_cluster(cluster, &ca, Role::Worker)?;
    journal.join_cluster(cluster, &ca, Role::Worker)?;
    let controller_root = tempfile::tempdir()?;
    let controller =
        crate::store::ControllerStore::open(&controller_root.path().join("controller.db"))?;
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
            .join_cluster(cluster, &digest(b"different CA"), Role::Worker)
            .is_err()
    );
    drop(journal);
    assert!(check_standalone(root.path()).is_err());
    assert!(!root.path().join("controller.db").exists());
    for damage in ["DELETE FROM node_cluster", "DROP TABLE node_cluster"] {
        let temp = tempfile::tempdir()?;
        drop(crate::store::WorkerJournal::open(
            &temp.path().join("worker.db"),
        )?);
        let connection = rusqlite::Connection::open(temp.path().join("worker.db"))?;
        connection.execute_batch(damage)?;
        assert!(check_standalone(temp.path()).is_err());
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_tls_enrollment_rotation_controller_restart_and_revocation() -> Result {
    use axum::http::Method;
    let root = tempfile::tempdir()?;
    let service = Service::default();
    let controller = NodeId::new();
    let address = endpoint()?;
    let info = service
        .initialize(root.path(), controller, address, ControlTransport::Tcp)
        .await?;
    let grant = service
        .token(root.path().to_owned(), Role::Worker, 900)
        .await?;
    let grant_path = root.path().join("grant.json");
    crate::host::atomic_json(&grant_path, &grant)?;
    let state = root.path().join("worker");
    let member = join(&state, &grant_path, None).await?;
    assert_eq!(
        join(&state, &grant_path, None).await?.certificate_sha256,
        member.certificate_sha256
    );
    assert_eq!(probe(&state).await?.node, member.node);
    assert!(
        transport::request::<MemberInfo>(&info, None, Method::GET, "/worker/v1/identity", &())
            .await
            .is_err()
    );
    let credentials: serde_json::Value = private_read(&state.join("membership.json"))?;
    let certificate = credentials["certificate"]["certificate"]
        .as_str()
        .ok_or("missing certificate")?;
    let key = credentials["key"].as_str().ok_or("missing key")?;
    assert!(
        transport::request::<serde_json::Value>(
            &info,
            Some((certificate, key)),
            Method::POST,
            "/v1/instances",
            &()
        )
        .await
        .is_err()
    );
    let mut wrong = info.clone();
    wrong.ca_certificate = pki::bootstrap(NodeId::new(), address)?.info.ca_certificate;
    assert!(
        transport::request::<MemberInfo>(&wrong, None, Method::GET, "/worker/v1/identity", &())
            .await
            .is_err()
    );
    let rotated = renew(&state).await?;
    assert_eq!(rotated.node, member.node);
    assert_ne!(rotated.certificate_sha256, member.certificate_sha256);
    service.shutdown().await;
    let restarted = Service::default();
    restarted.resume(root.path(), controller).await?;
    assert_eq!(
        probe(&state).await?.certificate_sha256,
        rotated.certificate_sha256
    );
    restarted
        .revoke(root.path().to_owned(), member.node)
        .await?;
    assert!(probe(&state).await.is_err());
    assert!(renew(&state).await.is_err());
    restarted.shutdown().await;
    Ok(())
}

#[test]
fn test_libp2p_control_without_a_profile_rejects_before_bootstrap_persistence() -> Result {
    let root = tempfile::tempdir()?;
    let result = initialize(
        root.path(),
        NodeId::new(),
        endpoint()?,
        ControlTransport::Libp2p,
    );
    assert_eq!(
        result.err().map(|e| e.kind()),
        Some(io::ErrorKind::InvalidInput)
    );
    assert!(!root.path().join("cluster").exists());
    Ok(())
}

#[tokio::test]
async fn test_invalid_cluster_trust_rejects_before_creating_enrollment_state() -> Result {
    let temporary = tempfile::tempdir()?;
    let initial = pki::bootstrap(NodeId::new(), endpoint()?)?;
    for missing_peer in [false, true] {
        let mut info = initial.info.clone();
        if missing_peer {
            info.control_transport = ControlTransport::Libp2p;
        } else {
            info.version = versions::STATE + 1;
        }
        let file = temporary.path().join("grant.json");
        crate::host::atomic_json(
            &file,
            &Grant {
                cluster: info,
                role: Role::Worker,
                expires_at: now()? + 900,
                token: "invalid-trust-never-dispatched".into(),
            },
        )?;
        let root = temporary.path().join("worker");
        let result = join(&root, &file, None).await;
        assert_eq!(
            result.err().map(|e| e.kind()),
            Some(io::ErrorKind::InvalidInput)
        );
        assert!(!root.exists());
    }
    Ok(())
}

#[tokio::test]
async fn test_missing_enrollment_file_does_not_create_node_state() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = temporary.path().join("worker");
    let result = join(&root, &temporary.path().join("missing.json"), None).await;
    assert_eq!(
        result.err().map(|error| error.kind()),
        Some(io::ErrorKind::NotFound)
    );
    assert!(!root.exists());
    Ok(())
}
