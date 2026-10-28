use super::*;
use crate::{
    cluster::{
        self, CERT_SECONDS, Enrollment, Service, now, transport,
        worker::{Membership, load_membership, verify_as},
    },
    store::WorkerJournal,
};
use std::{fs, path::PathBuf};

type Result = std::result::Result<(), Box<dyn std::error::Error>>;

async fn fixture(
    age: i64,
) -> std::result::Result<(tempfile::TempDir, Service, PathBuf), Box<dyn std::error::Error>> {
    fixture_as(age, Role::Worker).await
}

async fn fixture_as(
    age: i64,
    role: Role,
) -> std::result::Result<(tempfile::TempDir, Service, PathBuf), Box<dyn std::error::Error>> {
    fixture_transport(age, role, false).await
}

async fn fixture_transport(
    age: i64,
    role: Role,
    peer: bool,
) -> std::result::Result<(tempfile::TempDir, Service, PathBuf), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let endpoint = listener.local_addr()?.try_into()?;
    drop(listener);
    let service = Service::default();
    let worker = root.path().join("worker");
    crate::supervisor::private_directory(&worker)?;
    if peer {
        configure_peers(root.path(), &worker)?;
    }
    let info = service
        .initialize(
            root.path(),
            NodeId::new(),
            endpoint,
            if peer {
                cluster::ControlTransport::Libp2p
            } else {
                cluster::ControlTransport::Tcp
            },
        )
        .await?;
    let identity = transport::identity(root.path())?;
    let mut journal = WorkerJournal::open(&worker.join("worker.db"))?;
    journal.join_cluster(info.id, &digest(info.ca_certificate.as_bytes()), role)?;
    let node = journal.node_id()?;
    drop(journal);
    let key = KeyPair::generate()?;
    let past = now()? - age;
    let mut registry = Registry::open(&root.path().join("cluster"), &identity)?;
    let token = registry.token(role, 900, past)?;
    let certificate = registry.enroll(
        &Enrollment {
            cluster: info.id,
            node,
            role,
            token: token.token,
            csr: pki::csr(&key)?,
        },
        past,
    )?;
    if peer {
        let peer = cell_p2p::Identity::load(&worker.join("peer"))?;
        let request =
            cluster::peers::BindRequest::sign(&peer, &certificate.member, RequestId::new())?;
        registry.bind_peer(&certificate.member.certificate_sha256, role, &request, past)?;
    }
    crate::host::atomic_json(
        &worker.join("membership.json"),
        &Membership {
            cluster: info,
            key: key.serialize_pem(),
            certificate,
        },
    )?;
    Ok((root, service, worker))
}

fn configure_peers(controller: &Path, worker: &Path) -> io::Result<()> {
    use cell_p2p::{Config, Identity, Limits, Management, Peer};
    use std::collections::BTreeSet;
    let controller_id = Identity::create(&controller.join("peer"))
        .map_err(io::Error::other)?
        .peer_id();
    let worker_id = Identity::create(&worker.join("peer"))
        .map_err(io::Error::other)?
        .peer_id();
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();
    drop(listener);
    let protocols = BTreeSet::from([
        cluster::peers::CONTROL_PROTOCOL.into(),
        cluster::peers::BULK_PROTOCOL.into(),
        cluster::peers::DATA_PROTOCOL.into(),
    ]);
    for (directory, remote, listen, addresses) in [
        (
            controller,
            worker_id,
            format!("/ip4/127.0.0.1/tcp/{port}"),
            vec![],
        ),
        (
            worker,
            controller_id,
            "/ip4/127.0.0.1/tcp/0".into(),
            vec![
                format!("/ip4/127.0.0.1/tcp/{port}/p2p/{controller_id}")
                    .parse()
                    .map_err(io::Error::other)?,
            ],
        ),
    ] {
        cluster::p2p::configure(
            directory,
            &Config {
                network: "credential-recovery-tests".into(),
                listen: vec![listen.parse().map_err(io::Error::other)?],
                advertise: vec![],
                peers: vec![Peer {
                    id: remote,
                    addresses,
                    protocols: protocols.clone(),
                    gossip: false,
                }],
                protocols: BTreeSet::new(),
                management: Some(Management {
                    priority_protocols: BTreeSet::new(),
                    domain: "auto".into(),
                    protocols: protocols.clone(),
                }),
                topics: BTreeSet::new(),
                relays: vec![],
                relay_server: None,
                limits: Limits::default(),
            },
        )?;
    }
    Ok(())
}

#[tokio::test]
async fn test_expired_peer_credentials_rebind_before_installation_and_replay_without_changing_identity()
-> Result {
    for role in [Role::Worker, Role::Proxy] {
        let (root, service, worker) = fixture_transport(2 * CERT_SECONDS, role, true).await?;
        let original = fs::read(worker.join("membership.json"))?;
        let journal = fs::read(worker.join("worker.db"))?;
        let peer = cell_p2p::Identity::load(&worker.join("peer"))?.peer_id();
        let request = recovery_request_as(&worker, false, role)?;
        let response = service
            .recover_credentials(root.path().to_owned(), request)
            .await?;
        let mut wrong = response.clone();
        wrong.certificate.certificate = load_membership_as(&worker, role)?.certificate.certificate;
        assert!(recover_as(&worker, wrong, role).await.is_err());
        assert_eq!(fs::read(worker.join("membership.json"))?, original);
        assert!(!worker.join("peer/peer.sock").exists());
        let recovered = recover_as(&worker, response.clone(), role).await?;
        assert_eq!(recovered.node, response.request.node);
        assert_eq!(recovered.role, role);
        assert_eq!(fs::read(worker.join("worker.db"))?, journal);
        let bindings = service.peer_bindings(root.path().to_owned()).await?;
        assert_eq!(bindings[0].peer, peer);
        assert_eq!(bindings[0].generation, 2);
        assert_eq!(bindings[0].certificate_sha256, recovered.certificate_sha256);
        assert_eq!(
            recover_as(&worker, response, role)
                .await?
                .certificate_sha256,
            recovered.certificate_sha256
        );
        assert_eq!(
            service.peer_bindings(root.path().to_owned()).await?[0].generation,
            2
        );
        assert!(!worker.join("recovery.pending.json").exists());
        assert!(!worker.join("peer/peer.sock").exists());
        service.shutdown().await;
    }
    Ok(())
}

#[tokio::test]
async fn test_peer_recovery_resumes_after_binding_commit_before_membership_publication() -> Result {
    let (root, service, worker) = fixture_transport(2 * CERT_SECONDS, Role::Worker, true).await?;
    let original = fs::read(worker.join("membership.json"))?;
    let request = recovery_request(&worker, false)?;
    let response = service
        .recover_credentials(root.path().to_owned(), request)
        .await?;
    let pending: Pending = private_read(&worker.join("recovery.pending.json"))?;
    let mut member = load_membership(&worker)?;
    member.key = pending.key;
    member.certificate = response.certificate.clone();
    let network = cluster::p2p::Network::client(&worker, &member.cluster).await?;
    let binding = cluster::peers::bind_membership(&worker, Role::Worker, &member).await;
    cluster::p2p::Network::finish(network, binding).await?;
    assert_eq!(fs::read(worker.join("membership.json"))?, original);
    assert!(worker.join("recovery.pending.json").exists());
    recover(&worker, response.clone()).await?;
    // Also resume after membership publication but before pending-file cleanup.
    crate::host::atomic_json(
        &worker.join("recovery.pending.json"),
        &Pending {
            request: response.request.clone(),
            key: member.key,
        },
    )?;
    recover(&worker, response).await?;
    assert_eq!(
        service.peer_bindings(root.path().to_owned()).await?[0].generation,
        2
    );
    assert!(!worker.join("recovery.pending.json").exists());
    assert!(!worker.join("peer/peer.sock").exists());
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_tls_credentials_recover_with_the_same_node_and_unchanged_worker_history() -> Result
{
    let (root, service, worker) = fixture(2 * CERT_SECONDS).await?;
    let before = load_membership(&worker)?;
    let journal = fs::read(worker.join("worker.db"))?;
    assert!(cluster::probe(&worker).await.is_err());
    assert!(cluster::renew(&worker).await.is_err());
    let request = recovery_request(&worker, false)?;
    assert!(recovery_request(&worker, false)? == request);
    let pending = fs::read(worker.join("recovery.pending.json"))?;
    let response = service
        .recover_credentials(root.path().to_owned(), request.clone())
        .await?;
    let replay = service
        .recover_credentials(root.path().to_owned(), request)
        .await?;
    assert_eq!(
        response.certificate.certificate,
        replay.certificate.certificate
    );
    let actual = recover(&worker, replay).await?;
    assert_eq!(actual.node, before.certificate.member.node);
    assert_ne!(
        actual.certificate_sha256,
        before.certificate.member.certificate_sha256
    );
    assert_eq!(fs::read(worker.join("worker.db"))?, journal);
    assert_eq!(
        recover(&worker, response).await?.certificate_sha256,
        actual.certificate_sha256
    );
    assert!(!worker.join("renewal.pending.json").exists());
    assert!(!worker.join("recovery.pending.json").exists());
    assert!(!pending.is_empty());
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn superseded_recovery_receipts_never_reactivate_old_credentials_and_changed_requests_fail()
-> Result {
    let (root, service, worker) = fixture(0).await?;
    let old = load_membership(&worker)?;
    let request = recovery_request(&worker, false)?;
    let first = service
        .recover_credentials(root.path().to_owned(), request.clone())
        .await?;
    assert!(verify_as(&old, Role::Worker).await.is_err());
    let mut changed = request.clone();
    changed.csr = pki::csr(&KeyPair::generate()?)?;
    assert!(
        service
            .recover_credentials(root.path().to_owned(), changed)
            .await
            .is_err()
    );
    let next = recovery_request(&worker, true)?;
    assert!(next != request);
    let second = service
        .recover_credentials(root.path().to_owned(), next)
        .await?;
    assert!(
        service
            .recover_credentials(root.path().to_owned(), request)
            .await
            .is_err()
    );
    assert!(recover(&worker, first).await.is_err());
    recover(&worker, second).await?;
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_recovery_transaction_preserves_the_original_credential_and_can_retry() -> Result {
    let (root, service, worker) = fixture(0).await?;
    let old = load_membership(&worker)?;
    let request = recovery_request(&worker, false)?;
    let identity = transport::identity(root.path())?;
    let registry = Registry::open(&root.path().join("cluster"), &identity)?;
    registry.connection.execute_batch("CREATE TRIGGER deny_recovery BEFORE INSERT ON certificates BEGIN SELECT RAISE(ABORT,'injected credential publication failure'); END;")?;
    assert!(
        service
            .recover_credentials(root.path().to_owned(), request.clone())
            .await
            .is_err()
    );
    verify_as(&old, Role::Worker).await?;
    assert_eq!(
        registry
            .connection
            .query_row("SELECT count(*) FROM credential_recoveries", [], |row| row
                .get::<_, u32>(
                0
            ))?,
        0
    );
    registry
        .connection
        .execute_batch("DROP TRIGGER deny_recovery")?;
    let certificate = service
        .recover_credentials(root.path().to_owned(), request)
        .await?;
    recover(&worker, certificate).await?;
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreign_requests_wrong_response_keys_and_revoked_workers_cannot_change_membership()
-> Result {
    let (root, service, worker) = fixture(0).await?;
    let original = fs::read(worker.join("membership.json"))?;
    let request = recovery_request(&worker, false)?;
    let mut foreign = request.clone();
    foreign.cluster = ClusterId::new();
    assert!(
        service
            .recover_credentials(root.path().to_owned(), foreign)
            .await
            .is_err()
    );
    let response = service
        .recover_credentials(root.path().to_owned(), request.clone())
        .await?;
    let mut wrong_key = response.clone();
    wrong_key.certificate.certificate = load_membership(&worker)?.certificate.certificate;
    assert!(recover(&worker, wrong_key).await.is_err());
    assert_eq!(fs::read(worker.join("membership.json"))?, original);
    assert!(worker.join("recovery.pending.json").exists());
    service.revoke(root.path().to_owned(), request.node).await?;
    assert!(
        service
            .recover_credentials(root.path().to_owned(), request)
            .await
            .is_err()
    );
    assert!(recover(&worker, response).await.is_err());
    assert_eq!(fs::read(worker.join("membership.json"))?, original);
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_lock_protects_preparation_and_installation_and_public_requests_contain_no_key()
-> Result {
    let (root, service, worker) = fixture(0).await?;
    let guard = lock(&worker)?;
    assert!(recovery_request(&worker, false).is_err());
    drop(guard);
    let request = recovery_request(&worker, false)?;
    let encoded = serde_json::to_string(&request)?;
    assert!(!encoded.contains("PRIVATE KEY"));
    let response = service
        .recover_credentials(root.path().to_owned(), request)
        .await?;
    let guard = lock(&worker)?;
    assert!(recover(&worker, response.clone()).await.is_err());
    drop(guard);
    recover(&worker, response).await?;
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_proxy_recovery_preserves_its_role_journal_and_route_files() -> Result {
    let (root, service, proxy) = fixture_as(CERT_SECONDS + 60, Role::Proxy).await?;
    let before = load_membership_as(&proxy, Role::Proxy)?;
    let journal = fs::read(proxy.join("worker.db"))?;
    for name in [
        "proxy-definition.json",
        "proxy-route.json",
        "proxy-status.json",
    ] {
        crate::host::atomic_json(&proxy.join(name), &serde_json::json!({"retained":name}))?;
    }
    let saved = [
        "proxy-definition.json",
        "proxy-route.json",
        "proxy-status.json",
    ]
    .map(|name| fs::read(proxy.join(name)))
    .into_iter()
    .collect::<std::result::Result<Vec<_>, _>>()?;
    assert!(cluster::proxy::probe(&proxy).await.is_err());
    let request = cluster::proxy::recovery_request(&proxy, false)?;
    assert!(cluster::proxy::recovery_request(&proxy, false)? == request);
    assert!(!serde_json::to_string(&request)?.contains("PRIVATE KEY"));
    assert!(cluster::proxy::renew(&proxy).await.is_err());
    let response = service
        .recover_credentials(root.path().into(), request.clone())
        .await?;
    let replay = service
        .recover_credentials(root.path().into(), request)
        .await?;
    assert_eq!(
        response.certificate.certificate,
        replay.certificate.certificate
    );
    let recovered = cluster::proxy::recover(&proxy, replay).await?;
    assert_eq!(recovered.node, before.certificate.member.node);
    assert_eq!(recovered.role, Role::Proxy);
    assert_ne!(
        recovered.certificate_sha256,
        before.certificate.member.certificate_sha256
    );
    assert_eq!(fs::read(proxy.join("worker.db"))?, journal);
    for (name, bytes) in [
        "proxy-definition.json",
        "proxy-route.json",
        "proxy-status.json",
    ]
    .into_iter()
    .zip(saved)
    {
        assert_eq!(fs::read(proxy.join(name))?, bytes);
    }
    assert_eq!(
        cluster::proxy::recover(&proxy, response)
            .await?
            .certificate_sha256,
        recovered.certificate_sha256
    );
    let member = load_membership_as(&proxy, Role::Proxy)?;
    let der = pki::certificates(&member.certificate.certificate)?;
    let (_, leaf) =
        x509_parser::parse_x509_certificate(der[0].as_ref()).map_err(|_| "bad certificate")?;
    let usage = leaf.extended_key_usage()?.ok_or("missing usage")?;
    assert!(usage.value.client_auth && usage.value.server_auth);
    let names = leaf
        .subject_alternative_name()?
        .ok_or("missing relay name")?;
    assert_eq!(
        names.value.general_names,
        [
            x509_parser::extensions::GeneralName::URI(&format!(
                "spiffe://cell/{}/proxy/{}",
                member.cluster.id, recovered.node
            )),
            x509_parser::extensions::GeneralName::DNSName(&pki::proxy_name(recovered.node)),
        ]
    );
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proxy_recovery_refuses_worker_entry_points_forged_roles_and_live_actor_locks() -> Result {
    let (root, service, proxy) = fixture_as(0, Role::Proxy).await?;
    let original = fs::read(proxy.join("membership.json"))?;
    let guard = lock(&proxy)?;
    assert!(cluster::proxy::recovery_request(&proxy, false).is_err());
    drop(guard);
    assert!(recovery_request(&proxy, false).is_err());
    let request = cluster::proxy::recovery_request(&proxy, false)?;
    let response = service
        .recover_credentials(root.path().into(), request)
        .await?;
    assert!(recover(&proxy, response.clone()).await.is_err());
    let mut forged = response.clone();
    forged.certificate.member.role = Role::Worker;
    assert!(cluster::proxy::recover(&proxy, forged).await.is_err());
    assert_eq!(fs::read(proxy.join("membership.json"))?, original);
    let guard = lock(&proxy)?;
    assert!(
        cluster::proxy::recover(&proxy, response.clone())
            .await
            .is_err()
    );
    drop(guard);
    cluster::proxy::recover(&proxy, response).await?;
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn superseded_proxy_recovery_and_revocation_never_reactivate_old_keys() -> Result {
    let (root, service, proxy) = fixture_as(0, Role::Proxy).await?;
    let first_request = cluster::proxy::recovery_request(&proxy, false)?;
    let first = service
        .recover_credentials(root.path().into(), first_request.clone())
        .await?;
    let next = cluster::proxy::recovery_request(&proxy, true)?;
    let second = service
        .recover_credentials(root.path().into(), next.clone())
        .await?;
    assert!(
        service
            .recover_credentials(root.path().into(), first_request)
            .await
            .is_err()
    );
    assert!(cluster::proxy::recover(&proxy, first).await.is_err());
    cluster::proxy::recover(&proxy, second).await?;
    service.revoke(root.path().into(), next.node).await?;
    assert!(
        service
            .recover_credentials(root.path().into(), next)
            .await
            .is_err()
    );
    assert!(cluster::proxy::probe(&proxy).await.is_err());
    service.shutdown().await;
    Ok(())
}
