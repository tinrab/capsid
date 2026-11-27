use std::{fs, path::PathBuf};

use super::*;
use crate::{
    cluster::{
        self, CERT_SECONDS, Enrollment, Service,
        membership::{Membership, load_membership, verify},
        now, transport,
    },
    host::{self, StateLayout},
    store::WorkerJournal,
    testing::{Result, free_address},
};

async fn fixture(age: i64) -> Result<(tempfile::TempDir, Service, PathBuf)> {
    fixture_as(age, Role::Worker).await
}

async fn fixture_as(age: i64, role: Role) -> Result<(tempfile::TempDir, Service, PathBuf)> {
    fixture_transport(age, role, false).await
}

async fn fixture_transport(
    age: i64,
    role: Role,
    peer: bool,
) -> Result<(tempfile::TempDir, Service, PathBuf)> {
    let root = tempfile::tempdir()?;
    let endpoint = free_address()?.try_into()?;
    let service = Service::new(root.path().to_owned());
    let worker = root.path().join("worker");
    host::private_directory(&worker)?;
    if peer {
        configure_peers(root.path(), &worker)?;
    }
    let info = service
        .initialize(NodeId::new(),
            endpoint,
            if peer {
                cluster::ControlTransport::Libp2p
            } else {
                cluster::ControlTransport::Tcp
            },
        )
        .await?;
    let identity = Identity::load(root.path())?;
    let mut journal = WorkerJournal::open(&worker.worker_db())?;
    journal.join_cluster(info.id, &digest(info.ca_certificate.as_bytes()), role)?;
    let node = journal.node_id()?;
    drop(journal);
    let key = KeyPair::generate()?;
    let past = now()? - age;
    let mut registry = Registry::open(root.path(), identity.clone())?;
    let token = registry.token(900, past)?;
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
        let peer = cell_p2p::Identity::load(&worker.peer_directory())?;
        let request =
            cluster::peers::BindRequest::sign(&peer, &certificate.member, RequestId::new())?;
        registry.bind_peer(&certificate.member.certificate_sha256, role, &request, past)?;
    }
    host::atomic_json(
        &worker.membership(),
        &Membership {
            cluster: info,
            key: key.serialize_pem(),
            certificate,
        },
    )?;
    Ok((root, service, worker))
}

fn configure_peers(controller: &Path, worker: &Path) -> Result<()> {
    use std::collections::BTreeSet;

    use cell_p2p::{Config, Identity, Limits, Peer};
    let controller_id = Identity::create(&controller.peer_directory())?.peer_id();
    let worker_id = Identity::create(&worker.peer_directory())?.peer_id();
    let port = free_address()?.port();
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
            vec![format!("/ip4/127.0.0.1/tcp/{port}/p2p/{controller_id}").parse()?],
        ),
    ] {
        cluster::p2p::install_peer_profile(
            directory,
            &Config {
                network: "credential-recovery-tests".into(),
                listen: vec![listen.parse()?],
                advertise: vec![],
                peers: vec![Peer {
                    id: remote,
                    addresses,
                    protocols: protocols.clone(),
                    gossip: false,
                }],
                protocols: BTreeSet::new(),
                management: None,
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
        let original = fs::read(worker.membership())?;
        let journal = fs::read(worker.worker_db())?;
        let peer = cell_p2p::Identity::load(&worker.peer_directory())?.peer_id();
        let request = recovery_request(&worker, PendingRequest::Resume, role)?;
        let response = service
            .recover_credentials(request)
            .await?;
        let mut wrong = response.clone();
        wrong.certificate.certificate = load_membership(&worker, role)?.certificate.certificate;
        assert!(recover(&worker, wrong, role).await.is_err());
        assert_eq!(fs::read(worker.membership())?, original);
        assert!(!worker.join("peer/peer.sock").exists());
        let recovered = recover(&worker, response.clone(), role).await?;
        assert_eq!(recovered.node, response.request.node);
        assert_eq!(recovered.role, role);
        assert_eq!(fs::read(worker.worker_db())?, journal);
        let bindings = service.peer_bindings().await?;
        assert_eq!(bindings[0].peer, peer);
        assert_eq!(bindings[0].generation, 2);
        assert_eq!(bindings[0].certificate_sha256, recovered.certificate_sha256);
        assert_eq!(
            recover(&worker, response, role)
                .await?
                .certificate_sha256,
            recovered.certificate_sha256
        );
        assert_eq!(
            service.peer_bindings().await?[0].generation,
            2
        );
        assert!(!worker.recovery_pending().exists());
        assert!(!worker.join("peer/peer.sock").exists());
        service.shutdown().await;
    }
    Ok(())
}

#[tokio::test]
async fn test_peer_recovery_resumes_after_binding_commit_before_membership_publication() -> Result {
    let (root, service, worker) = fixture_transport(2 * CERT_SECONDS, Role::Worker, true).await?;
    let original = fs::read(worker.membership())?;
    let request = recovery_request(&worker, PendingRequest::Resume, Role::Worker)?;
    let response = service
        .recover_credentials(request)
        .await?;
    let pending: Pending = private_read(&worker.recovery_pending())?;
    let mut member = load_membership(&worker, Role::Worker)?;
    member.key = pending.key;
    member.certificate = response.certificate.clone();
    let network = cluster::p2p::Network::client(&worker, &member.cluster).await?;
    let binding = cluster::peers::bind_membership(&worker, Role::Worker, &member).await;
    cluster::p2p::Network::finish(network, binding).await?;
    assert_eq!(fs::read(worker.membership())?, original);
    assert!(worker.recovery_pending().exists());
    recover(&worker, response.clone(), Role::Worker).await?;
    // Also resume after membership publication but before pending-file cleanup.
    host::atomic_json(
        &worker.recovery_pending(),
        &Pending {
            request: response.request.clone(),
            key: member.key,
        },
    )?;
    recover(&worker, response, Role::Worker).await?;
    assert_eq!(
        service.peer_bindings().await?[0].generation,
        2
    );
    assert!(!worker.recovery_pending().exists());
    assert!(!worker.join("peer/peer.sock").exists());
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_expired_tls_credentials_recover_with_the_same_node_and_unchanged_worker_history()
-> Result {
    let (root, service, worker) = fixture(2 * CERT_SECONDS).await?;
    let before = load_membership(&worker, Role::Worker)?;
    let journal = fs::read(worker.worker_db())?;
    assert!(cluster::probe(&worker, Role::Worker).await.is_err());
    assert!(cluster::renew(&worker, Role::Worker).await.is_err());
    let request = recovery_request(&worker, PendingRequest::Resume, Role::Worker)?;
    assert!(recovery_request(&worker, PendingRequest::Resume, Role::Worker)? == request);
    let pending = fs::read(worker.recovery_pending())?;
    let response = service
        .recover_credentials(request.clone())
        .await?;
    let replay = service
        .recover_credentials(request)
        .await?;
    assert_eq!(
        response.certificate.certificate,
        replay.certificate.certificate
    );
    let actual = recover(&worker, replay, Role::Worker).await?;
    assert_eq!(actual.node, before.certificate.member.node);
    assert_ne!(
        actual.certificate_sha256,
        before.certificate.member.certificate_sha256
    );
    assert_eq!(fs::read(worker.worker_db())?, journal);
    assert_eq!(
        recover(&worker, response, Role::Worker).await?.certificate_sha256,
        actual.certificate_sha256
    );
    assert!(!worker.renewal_pending().exists());
    assert!(!worker.recovery_pending().exists());
    assert!(!pending.is_empty());
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_superseded_recovery_receipts_never_reactivate_old_credentials_and_changed_requests_fail()
-> Result {
    let (root, service, worker) = fixture(0).await?;
    let old = load_membership(&worker, Role::Worker)?;
    let request = recovery_request(&worker, PendingRequest::Resume, Role::Worker)?;
    let first = service
        .recover_credentials(request.clone())
        .await?;
    assert!(verify(&old, Role::Worker).await.is_err());
    let mut changed = request.clone();
    changed.csr = pki::csr(&KeyPair::generate()?)?;
    assert!(
        service
            .recover_credentials(changed)
            .await
            .is_err()
    );
    let next = recovery_request(&worker, PendingRequest::Replace, Role::Worker)?;
    assert!(next != request);
    let second = service
        .recover_credentials(next)
        .await?;
    assert!(
        service
            .recover_credentials(request)
            .await
            .is_err()
    );
    assert!(recover(&worker, first, Role::Worker).await.is_err());
    recover(&worker, second, Role::Worker).await?;
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_failed_recovery_transaction_preserves_the_original_credential_and_can_retry() -> Result
{
    let (root, service, worker) = fixture(0).await?;
    let old = load_membership(&worker, Role::Worker)?;
    let request = recovery_request(&worker, PendingRequest::Resume, Role::Worker)?;
    let identity = Identity::load(root.path())?;
    let registry = Registry::open(root.path(), identity.clone())?;
    registry.connection.execute_batch_unreplicated(
        "CREATE TRIGGER deny_recovery BEFORE INSERT ON certificates BEGIN SELECT
        RAISE(ABORT,'injected credential publication failure'); END;",
    )?;
    assert!(
        service
            .recover_credentials(request.clone())
            .await
            .is_err()
    );
    verify(&old, Role::Worker).await?;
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
        .execute_batch_unreplicated("DROP TRIGGER deny_recovery")?;
    let certificate = service
        .recover_credentials(request)
        .await?;
    recover(&worker, certificate, Role::Worker).await?;
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_foreign_requests_wrong_response_keys_and_revoked_workers_cannot_change_membership()
-> Result {
    let (root, service, worker) = fixture(0).await?;
    let original = fs::read(worker.membership())?;
    let request = recovery_request(&worker, PendingRequest::Resume, Role::Worker)?;
    let mut foreign = request.clone();
    foreign.cluster = ClusterId::new();
    assert!(
        service
            .recover_credentials(foreign)
            .await
            .is_err()
    );
    let response = service
        .recover_credentials(request.clone())
        .await?;
    let mut wrong_key = response.clone();
    wrong_key.certificate.certificate = load_membership(&worker, Role::Worker)?.certificate.certificate;
    assert!(recover(&worker, wrong_key, Role::Worker).await.is_err());
    assert_eq!(fs::read(worker.membership())?, original);
    assert!(worker.recovery_pending().exists());
    service.revoke(request.node).await?;
    assert!(
        service
            .recover_credentials(request)
            .await
            .is_err()
    );
    assert!(recover(&worker, response, Role::Worker).await.is_err());
    assert_eq!(fs::read(worker.membership())?, original);
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_worker_lock_protects_preparation_and_installation_and_public_requests_contain_no_key()
-> Result {
    let (root, service, worker) = fixture(0).await?;
    let guard = lock(&worker)?;
    assert!(recovery_request(&worker, PendingRequest::Resume, Role::Worker).is_err());
    drop(guard);
    let request = recovery_request(&worker, PendingRequest::Resume, Role::Worker)?;
    let encoded = serde_json::to_string(&request)?;
    assert!(!encoded.contains("PRIVATE KEY"));
    let response = service
        .recover_credentials(request)
        .await?;
    let guard = lock(&worker)?;
    assert!(recover(&worker, response.clone(), Role::Worker).await.is_err());
    drop(guard);
    recover(&worker, response, Role::Worker).await?;
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_expired_proxy_recovery_preserves_its_role_journal_and_route_files() -> Result {
    let (root, service, proxy) = fixture_as(CERT_SECONDS + 60, Role::Proxy).await?;
    let before = load_membership(&proxy, Role::Proxy)?;
    let journal = fs::read(proxy.worker_db())?;
    for name in [
        "proxy-definition.json",
        "proxy-route.json",
        "proxy-status.json",
    ] {
        host::atomic_json(&proxy.join(name), &serde_json::json!({"retained":name}))?;
    }
    let saved = [
        "proxy-definition.json",
        "proxy-route.json",
        "proxy-status.json",
    ]
    .map(|name| fs::read(proxy.join(name)))
    .into_iter()
    .collect::<std::result::Result<Vec<_>, _>>()?;
    assert!(cluster::probe(&proxy, Role::Proxy).await.is_err());
    let request = cluster::recovery_request(&proxy, PendingRequest::Resume, Role::Proxy)?;
    assert!(cluster::recovery_request(&proxy, PendingRequest::Resume, Role::Proxy)? == request);
    assert!(!serde_json::to_string(&request)?.contains("PRIVATE KEY"));
    assert!(cluster::renew(&proxy, Role::Proxy).await.is_err());
    let response = service
        .recover_credentials(request.clone())
        .await?;
    let replay = service
        .recover_credentials(request)
        .await?;
    assert_eq!(
        response.certificate.certificate,
        replay.certificate.certificate
    );
    let recovered = cluster::recover(&proxy, replay, Role::Proxy).await?;
    assert_eq!(recovered.node, before.certificate.member.node);
    assert_eq!(recovered.role, Role::Proxy);
    assert_ne!(
        recovered.certificate_sha256,
        before.certificate.member.certificate_sha256
    );
    assert_eq!(fs::read(proxy.worker_db())?, journal);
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
        cluster::recover(&proxy, response, Role::Proxy)
            .await?
            .certificate_sha256,
        recovered.certificate_sha256
    );
    let member = load_membership(&proxy, Role::Proxy)?;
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
async fn test_proxy_recovery_refuses_worker_entry_points_forged_roles_and_live_actor_locks()
-> Result {
    let (root, service, proxy) = fixture_as(0, Role::Proxy).await?;
    let original = fs::read(proxy.membership())?;
    let guard = lock(&proxy)?;
    assert!(cluster::recovery_request(&proxy, PendingRequest::Resume, Role::Proxy).is_err());
    drop(guard);
    assert!(recovery_request(&proxy, PendingRequest::Resume, Role::Worker).is_err());
    let request = cluster::recovery_request(&proxy, PendingRequest::Resume, Role::Proxy)?;
    let response = service
        .recover_credentials(request)
        .await?;
    assert!(recover(&proxy, response.clone(), Role::Worker).await.is_err());
    let mut forged = response.clone();
    forged.certificate.member.role = Role::Worker;
    assert!(cluster::recover(&proxy, forged, Role::Proxy).await.is_err());
    assert_eq!(fs::read(proxy.membership())?, original);
    let guard = lock(&proxy)?;
    assert!(
        cluster::recover(&proxy, response.clone(), Role::Proxy)
            .await
            .is_err()
    );
    drop(guard);
    cluster::recover(&proxy, response, Role::Proxy).await?;
    service.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_superseded_proxy_recovery_and_revocation_never_reactivate_old_keys() -> Result {
    let (root, service, proxy) = fixture_as(0, Role::Proxy).await?;
    let first_request = cluster::recovery_request(&proxy, PendingRequest::Resume, Role::Proxy)?;
    let first = service
        .recover_credentials(first_request.clone())
        .await?;
    let next = cluster::recovery_request(&proxy, PendingRequest::Replace, Role::Proxy)?;
    let second = service
        .recover_credentials(next.clone())
        .await?;
    assert!(
        service
            .recover_credentials(first_request)
            .await
            .is_err()
    );
    assert!(cluster::recover(&proxy, first, Role::Proxy).await.is_err());
    cluster::recover(&proxy, second, Role::Proxy).await?;
    service.revoke(next.node).await?;
    assert!(
        service
            .recover_credentials(next)
            .await
            .is_err()
    );
    assert!(cluster::probe(&proxy, Role::Proxy).await.is_err());
    service.shutdown().await;
    Ok(())
}
