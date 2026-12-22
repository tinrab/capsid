use std::{collections::BTreeSet, fs, future, net::TcpListener, sync, time::Duration};

use capsid_authority::Authority;
use capsid_cluster_protocol::{
    AsNode, BULK_PROTOCOL, CONTROL_PROTOCOL, DATA_PROTOCOL, IdentityQuery, Traffic, WorkerProtocol,
};
use capsid_core::{Category, files, testing::Result};
use capsid_durable_storage::Shards;
use capsid_error::{self as error, Error};
use capsid_host::{StateRoot, net, testing::free_address};
use capsid_identity::{ControlTransport, MemberInfo, private_read};
use capsid_ledger_storage::{Ledgers, NoLedgerKeys};
use capsid_membership::{
    p2p::{self, PeerTraffic, install_peer_profile},
    peers,
};
use capsid_model::{NodeId, RequestId, cluster::Role, time::UnixMillis, versions};
use capsid_p2p::{Config, Identity, Limits, Multiaddr, Peer, PeerId};
use capsid_placement::node::{Ingress, NodeAddress};
use tokio::{net::TcpStream, time};

use crate::{
    Service,
    blobs::BlobHolders,
    edge::Shares,
    ingress_server::{self, Serving},
    ledgers::SegmentPeers,
    private_calls::CallCounter,
    replicas::ReplicaPeers,
    testing,
};

fn address() -> Result<Multiaddr> {
    Ok(format!("/ip4/127.0.0.1/tcp/{}", free_address()?.port()).parse()?)
}

fn permission(id: PeerId, addresses: Vec<Multiaddr>) -> Peer {
    Peer {
        id,
        addresses,
        protocols: BTreeSet::from([
            CONTROL_PROTOCOL.into(),
            BULK_PROTOCOL.into(),
            DATA_PROTOCOL.into(),
        ]),
        gossip: false,
    }
}

fn profile(listen: Multiaddr, peers: Vec<Peer>) -> Config {
    Config {
        network: "capsid-control-tests".into(),
        listen: vec![listen],
        advertise: vec![],
        peers,
        protocols: BTreeSet::new(),
        management: None,
        topics: BTreeSet::new(),
        relays: vec![],
        relay_server: None,
        limits: Limits {
            operation_timeout_ms: 10_000,
            ..Limits::default()
        },
    }
}

#[tokio::test]
async fn test_independent_control_selection_preserves_peer_data_renewal_and_revocation_without_fallback()
-> Result {
    for control in [ControlTransport::Libp2p, ControlTransport::Tcp] {
        let temporary = tempfile::tempdir()?;
        let controller = StateRoot::new(temporary.path().join("controller"));
        let worker = StateRoot::new(temporary.path().join("worker"));
        files::private_directory(&controller)?;
        files::private_directory(&worker)?;
        let worker_identity = Identity::create(&worker.peer())?;
        let worker_peer = worker_identity.peer_id();
        let peer_address = address()?;
        install_peer_profile(
            &controller,
            &profile(peer_address.clone(), vec![permission(worker_peer, vec![])]),
        )?;
        let controller_peer = Identity::load(&controller.peer())?.peer_id();
        install_peer_profile(
            &worker,
            &profile(
                address()?,
                vec![permission(
                    controller_peer,
                    vec![
                        peer_address
                            .with_p2p(controller_peer)
                            .map_err(|_| Error::internal("conflicting peer address"))?,
                    ],
                )],
            ),
        )?;
        let service = Service::new(
            controller.clone(),
            Authority::isolated(&controller.controller_db())?,
        );
        let endpoint = free_address()?;
        // Holding the endpoint shows that a libp2p controller never binds it,
        // without trusting a freed port to stay free.
        let held = (control == ControlTransport::Libp2p)
            .then(|| TcpListener::bind(endpoint))
            .transpose()?;
        let info = service
            .initialize(NodeId::new(), endpoint.try_into()?, control)
            .await?;
        assert_eq!(info.libp2p, Some(controller_peer));
        assert_eq!(info.control_transport, control);
        let destination = capsid_cluster_protocol::control_destination(&info, info.primary()?)?;
        assert_eq!(
            destination,
            match control {
                ControlTransport::Tcp => NodeAddress::Tcp { endpoint },
                ControlTransport::Libp2p => NodeAddress::Libp2p {
                    peer: controller_peer
                },
            }
        );
        let mut invalid = info.clone();
        invalid.control_transport = ControlTransport::Libp2p;
        invalid.libp2p = None;
        assert!(capsid_cluster_protocol::control_destination(&invalid, info.primary()?).is_err());
        assert_eq!(
            capsid_cluster_protocol::control_destination(&info, info.primary()?)?,
            destination
        );
        if held.is_none() {
            assert!(TcpStream::connect(endpoint).await.is_ok());
        }

        let retained = controller.cluster().identity();
        let bytes = fs::read(&retained)?;
        let other = match control {
            ControlTransport::Tcp => ControlTransport::Libp2p,
            ControlTransport::Libp2p => ControlTransport::Tcp,
        };
        assert!(
            service
                .initialize(
                    capsid_identity::Identity::load(&controller)?.node,
                    capsid_identity::Identity::load(&controller)?
                        .endpoint
                        .ok_or("missing endpoint")?,
                    other,
                )
                .await
                .is_err()
        );
        assert_eq!(fs::read(retained)?, bytes);
        let grant = service.token(Role::Worker, 900).await?;
        let grant_file = temporary.path().join("grant.json");
        capsid_host::atomic_json(&grant_file, &grant)?;
        let enrolled =
            capsid_membership::join(&worker, private_read(&grant_file)?, None, Role::Worker)
                .await?;
        assert!(!worker.join("peer/peer.sock").exists());
        let bindings = service.peer_bindings().await?;
        assert_eq!(bindings.len(), 1);
        assert_eq!(bindings[0].node, enrolled.node);
        assert_eq!(bindings[0].peer, worker_peer);
        let reserved = capsid_cluster_protocol::BindRequest::sign(
            &Identity::load(&controller.peer())?,
            &enrolled,
            RequestId::new(),
        )?;
        assert!(service.replace_peer(worker_peer, reserved).await.is_err());
        assert_eq!(
            capsid_membership::probe(&worker, Role::Worker).await?.node,
            enrolled.node
        );
        let renewed = capsid_membership::renew(&worker, Role::Worker).await?;
        assert_eq!(renewed.node, enrolled.node);
        assert_ne!(renewed.certificate_sha256, enrolled.certificate_sha256);
        let bindings = service.peer_bindings().await?;
        assert_eq!(bindings[0].peer, worker_peer);
        assert_eq!(bindings[0].generation, 2);
        assert_eq!(Identity::load(&worker.peer())?.peer_id(), worker_peer);
        let member = capsid_membership::load_membership(&worker, Role::Worker)?;
        let mut network = p2p::Network::start(&worker, &member.cluster, PeerTraffic::Control)?
            .ok_or("missing worker peer runtime")?;
        network.require_data()?;
        if control == ControlTransport::Tcp {
            let mut unavailable = member.cluster.clone();
            unavailable.controllers = vec![free_address()?.try_into()?];
            // The live peer path must not rescue an unavailable selected TCP endpoint.
            assert!(
                capsid_cluster_protocol::connect(
                    &worker,
                    &unavailable,
                    capsid_cluster_protocol::Controller::Remote(unavailable.primary()?),
                    Traffic::Control
                )
                .await
                .is_err()
            );
        }
        let alpn = b"capsid-peer-data-test-v1";
        let server = capsid_identity::node_server(
            &member.cluster,
            &member.certificate.certificate,
            &member.key,
            vec![alpn.to_vec()],
        )?;
        let mut client = capsid_identity::client(&member.cluster, Some(member.credentials()))?;
        client.alpn_protocols = vec![alpn.to_vec()];
        let name =
            rustls::pki_types::ServerName::try_from(capsid_identity::worker_name(enrolled.node))?;
        let payload = [0, 255, 128, 1, 0, 13, 10, 42];
        let route = Ingress::Libp2p {
            version: versions::CLUSTER_PROTOCOL,
            peer: worker_peer,
            connected: true,
        };
        assert_eq!(route.endpoint(), None);
        let serving = async {
            use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
            let incoming = network
                .incoming
                .recv()
                .await
                .ok_or_else(|| Error::internal("worker receiver closed"))?;
            assert!(incoming.management);
            assert_eq!(incoming.peer, controller_peer);
            assert_eq!(incoming.protocol, DATA_PROTOCOL);
            let forwarded = net::serve_bridged(incoming.stream, |socket| async {
                let mut stream = tokio_rustls::TlsAcceptor::from(sync::Arc::new(server))
                    .accept(socket)
                    .await?;
                let mut bytes = [0; 8];
                stream.read_exact(&mut bytes).await?;
                assert_eq!(bytes, payload);
                stream.write_all(&bytes).await?;
                stream.flush().await?;
                let result = future::pending::<error::Result<()>>().await;
                drop(stream);
                result
            });
            p2p::with_authority(&worker, Role::Worker, incoming.peer, |_| forwarded).await
        };
        let requesting = async {
            use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
            let socket = p2p::connect_data(&controller, route).await?;
            let mut stream = tokio_rustls::TlsConnector::from(sync::Arc::new(client))
                .connect(name, socket)
                .await?;
            assert_eq!(stream.get_ref().1.alpn_protocol(), Some(alpn.as_slice()));
            stream.write_all(&payload).await?;
            stream.flush().await?;
            let mut response = [0; 8];
            stream.read_exact(&mut response).await?;
            assert_eq!(response, payload);
            service.revoke(enrolled.node).await?;
            assert!(stream.read_u8().await.is_err());
            Ok::<_, Error>(())
        };
        let (served, requested) = time::timeout(Duration::from_secs(15), async {
            tokio::join!(serving, requesting)
        })
        .await?;
        requested?;
        assert_eq!(
            served.err().map(|error| error.category()),
            Some(Category::PermissionDenied)
        );
        assert!(
            capsid_membership::probe(&worker, Role::Worker)
                .await
                .is_err()
        );
        assert!(service.peer_bindings().await?[0].revoked);
        network.shutdown().await?;
        assert!(!worker.join("peer/peer.sock").exists());
        service.shutdown().await;
        assert!(!controller.join("peer/peer.sock").exists());
    }
    Ok(())
}

#[test]
fn test_unknown_management_protocol_fails_before_creating_identity_or_profile() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let mut config = p2p::normalize_peer_profile(&profile(address()?, vec![]))?;
    config
        .management
        .as_mut()
        .ok_or("missing management")?
        .protocols
        .insert("unknown-management-v1".into());
    assert!(install_peer_profile(&state, &config).is_err());
    assert!(!state.peer().exists());
    Ok(())
}

#[test]
fn test_oversized_peer_profile_fails_before_identity_creation() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let mut config = profile(address()?, vec![]);
    config.protocols = (0..16)
        .map(|index| format!("protocol-{index}-{}", "x".repeat(48)))
        .collect();
    config.peers = (0..128)
        .map(|_| Peer {
            id: PeerId::random(),
            addresses: vec![],
            protocols: config.protocols.clone(),
            gossip: false,
        })
        .collect();
    config.validate()?;
    assert!(install_peer_profile(&state, &config).is_err());
    assert!(!state.peer().exists());
    Ok(())
}

#[test]
fn test_worker_data_preflight_requires_its_control_peer_permission() -> Result {
    let root = tempfile::tempdir()?;
    let controller = Identity::create(&root.path().join("controller"))?.peer_id();
    let worker = StateRoot::new(root.path().join("worker"));
    files::private_directory(&worker)?;
    let mut permission = permission(controller, vec![]);
    permission.protocols.remove(DATA_PROTOCOL);
    install_peer_profile(&worker, &profile(address()?, vec![permission]))?;
    let mut identity = testing::authority()?;
    identity.info.libp2p = Some(controller);
    assert_eq!(
        p2p::Network::start(&worker, &identity.info, PeerTraffic::Data)
            .err()
            .map(|error| error.category()),
        Some(Category::InvalidInput)
    );
    assert!(!worker.join("peer/peer.sock").exists());
    Ok(())
}

#[test]
fn test_retained_profile_cannot_disable_control_reservation_before_startup() -> Result {
    let root = tempfile::tempdir()?;
    let controller = Identity::create(&root.path().join("controller"))?.peer_id();
    let worker = StateRoot::new(root.path().join("worker"));
    files::private_directory(&worker)?;
    install_peer_profile(
        &worker,
        &profile(address()?, vec![permission(controller, vec![])]),
    )?;
    let path = worker.peer().config();
    let mut config: Config = private_read(&path)?;
    config
        .management
        .as_mut()
        .ok_or("missing management profile")?
        .priority_protocols
        .clear();
    capsid_host::atomic_json(&path, &config)?;
    let mut identity = testing::authority()?;
    identity.info.libp2p = Some(controller);
    assert_eq!(
        p2p::Network::start(&worker, &identity.info, PeerTraffic::Control)
            .err()
            .map(|error| error.category()),
        Some(Category::InvalidInput)
    );
    assert!(!worker.join("peer/peer.sock").exists());
    assert!(!worker.join("peer/control.sock").exists());
    Ok(())
}

#[tokio::test]
async fn test_enrollment_preflight_preserves_key_and_intent_while_correcting_profile() -> Result {
    let temporary = tempfile::tempdir()?;
    let node = StateRoot::new(temporary.path().join("worker"));
    let controller = Identity::create(&temporary.path().join("controller-peer"))?.peer_id();
    let endpoint = free_address()?.try_into()?;
    let mut authority = testing::bootstrap(NodeId::new(), endpoint)?;
    authority.info.libp2p = Some(controller);
    let grant = capsid_cluster_protocol::Grant {
        cluster: authority.info,
        role: Role::Worker,
        expires_at: UnixMillis::now() + Duration::from_mins(15),
        token: "a".repeat(64),
    };
    let file = temporary.path().join("grant.json");
    capsid_host::atomic_json(&file, &grant)?;

    let initial = profile(address()?, vec![permission(controller, vec![])]);
    assert!(
        capsid_membership::join(&node, private_read(&file)?, Some(&initial), Role::Worker)
            .await
            .is_err()
    );
    let key = fs::read(node.join("peer/identity.json"))?;
    let pending = fs::read(node.enrollment_pending())?;
    assert!(node.worker_db().exists());

    let mut invalid = initial.clone();
    invalid.peers[0].protocols.remove(CONTROL_PROTOCOL);
    let retained = fs::read(node.peer().config())?;
    assert!(
        capsid_membership::join(&node, private_read(&file)?, Some(&invalid), Role::Worker)
            .await
            .is_err()
    );
    assert_eq!(fs::read(node.peer().config())?, retained);
    assert_eq!(fs::read(node.join("peer/identity.json"))?, key);
    assert_eq!(fs::read(node.enrollment_pending())?, pending);

    let mut corrected = initial;
    corrected.limits.connections += 1;
    assert!(
        capsid_membership::join(&node, private_read(&file)?, Some(&corrected), Role::Worker)
            .await
            .is_err()
    );
    let expected = p2p::normalize_peer_profile(&corrected)?;
    let actual: Config = private_read(&node.peer().config())?;
    assert_eq!(serde_json::to_vec(&actual)?, serde_json::to_vec(&expected)?);
    assert_eq!(fs::read(node.join("peer/identity.json"))?, key);
    assert_eq!(fs::read(node.enrollment_pending())?, pending);
    Ok(())
}

#[tokio::test]
async fn test_invalid_enrollment_profile_has_no_key_journal_or_pending_intent() -> Result {
    let temporary = tempfile::tempdir()?;
    let node = StateRoot::new(temporary.path().join("worker"));
    let controller = Identity::create(&temporary.path().join("controller-peer"))?.peer_id();
    let mut authority = testing::authority()?;
    authority.info.libp2p = Some(controller);
    let grant = capsid_cluster_protocol::Grant {
        cluster: authority.info,
        role: Role::Worker,
        expires_at: UnixMillis::now() + Duration::from_mins(15),
        token: "b".repeat(64),
    };
    let file = temporary.path().join("grant.json");
    capsid_host::atomic_json(&file, &grant)?;
    let invalid = profile(address()?, vec![]);
    assert!(
        capsid_membership::join(&node, private_read(&file)?, Some(&invalid), Role::Worker)
            .await
            .is_err()
    );
    assert!(!node.join("peer/identity.json").exists());
    assert!(!node.peer().config().exists());
    assert!(!node.worker_db().exists());
    assert!(!node.enrollment_pending().exists());
    Ok(())
}

#[tokio::test]
async fn test_explicit_activation_preserves_node_history_and_requires_controller_replacement()
-> Result {
    use capsid_membership::peers::{self, Activation};
    for role in [Role::Worker, Role::Proxy] {
        let temporary = tempfile::tempdir()?;
        let controller = StateRoot::new(temporary.path().join("controller"));
        let node = StateRoot::new(temporary.path().join("node"));
        files::private_directory(&controller)?;
        files::private_directory(&node)?;
        let old = Identity::create(&node.peer())?.peer_id();
        let replacement = temporary.path().join("replacement");
        let new = Identity::create(&replacement)?.peer_id();
        let listen = address()?;
        install_peer_profile(
            &controller,
            &profile(
                listen.clone(),
                vec![permission(old, vec![]), permission(new, vec![])],
            ),
        )?;
        let control = Identity::load(&controller.peer())?.peer_id();
        install_peer_profile(
            &node,
            &profile(
                address()?,
                vec![permission(
                    control,
                    vec![
                        listen
                            .with_p2p(control)
                            .map_err(|_| "conflicting control address")?,
                    ],
                )],
            ),
        )?;
        let service = Service::new(
            controller.clone(),
            Authority::isolated(&controller.controller_db())?,
        );
        let endpoint = free_address()?.try_into()?;
        let info = service
            .initialize(NodeId::new(), endpoint, ControlTransport::Libp2p)
            .await?;
        let grant = service.token(role, 900).await?;
        let file = temporary.path().join("grant.json");
        capsid_host::atomic_json(&file, &grant)?;
        let enrolled = capsid_membership::join(&node, private_read(&file)?, None, role).await?;
        let networking = peers::inspect(&node, role).await?;
        assert_eq!(networking.node, enrolled.node);
        assert_eq!(networking.local_peer, Some(old));
        assert_eq!(networking.controller_peer, Some(control));
        assert!(matches!(
            networking.runtime,
            Some(peers::RuntimeInspection::Unavailable { .. })
        ));
        let membership = fs::read(node.membership())?;
        let profile = fs::read(node.peer().config())?;
        let original: Config = serde_json::from_slice(&profile)?;
        assert!(peers::activate(&node, PeerId::random(), &replacement, role).is_err());
        assert!(!node.join("peer-activation.json").exists());
        {
            let _running = capsid_membership::lock(&node)?;
            assert!(peers::activate(&node, old, &replacement, role).is_err());
            assert!(peers::configure_profile(&node, &original).is_err());
        }
        {
            let member = capsid_membership::load_membership(&node, role)?;
            let network = p2p::Network::start(&node, &member.cluster, PeerTraffic::Control)?
                .ok_or("missing runtime")?;
            assert!(peers::activate(&node, old, &replacement, role).is_err());
            assert!(peers::configure_profile(&node, &original).is_err());
            assert!(!node.join("peer-activation.json").exists());
            network.shutdown().await?;
        }
        let mut updated = original.clone();
        updated.limits.connections += 1;
        let reservation = peers::configure_profile(&node, &updated)?;
        assert_eq!(p2p::peer_memory_reservation(&node)?, Some(reservation));
        let valid = fs::read(node.peer().config())?;
        updated.peers[0].protocols.remove(CONTROL_PROTOCOL);
        assert!(peers::configure_profile(&node, &updated).is_err());
        assert_eq!(fs::read(node.peer().config())?, valid);
        peers::configure_profile(&node, &original)?;
        assert_eq!(fs::read(node.peer().config())?, profile);
        let intent = Activation {
            version: versions::STATE_RECORD,
            cluster: enrolled.cluster,
            node: enrolled.node,
            role,
            expected: old,
            peer: new,
        };
        capsid_host::atomic_json(&node.join("peer-activation.json"), &intent)?;
        let member = capsid_membership::load_membership(&node, role)?;
        assert!(p2p::Network::start(&node, &member.cluster, PeerTraffic::Control).is_err());
        assert!(!node.join("peer/peer.sock").exists());
        assert_eq!(peers::activate(&node, old, &replacement, role)?, intent);
        assert_eq!(peers::activate(&node, old, &replacement, role)?, intent);
        assert_eq!(Identity::load(&node.peer())?.peer_id(), new);
        assert_eq!(fs::read(node.membership())?, membership);
        assert_eq!(fs::read(node.peer().config())?, profile);
        // An installed local key has no authority until an administrator accepts it.
        assert!(peers::bind(&node, role).await.is_err());
        assert!(!node.join("peer/peer.sock").exists());
        let proof = peers::replacement_proof(&node, &replacement, role)?;
        let accepted = service.replace_peer(old, proof).await?;
        let bound = peers::bind(&node, role).await?;
        assert_eq!(bound.peer, new);
        assert_eq!(bound.node, enrolled.node);
        assert_eq!(bound.generation, accepted.generation);
        assert_eq!(bound.certificate_sha256, enrolled.certificate_sha256);
        assert!(peers::activate(&node, PeerId::random(), &replacement, role).is_err());
        assert_eq!(fs::read(node.membership())?, membership);
        assert_eq!(fs::read(node.peer().config())?, profile);
        assert!(!node.join("peer/peer.sock").exists());
        service.shutdown().await;
        let mut controller_profile: Config = private_read(&controller.peer().config())?;
        controller_profile.limits.connections += 1;
        peers::configure_profile(&controller, &controller_profile)?;
        let restarted = Service::new(controller.clone(), service.authority().clone());
        let retained = restarted
            .initialize(
                capsid_identity::Identity::load(&controller)?.node,
                capsid_identity::Identity::load(&controller)?
                    .endpoint
                    .ok_or("missing endpoint")?,
                ControlTransport::Libp2p,
            )
            .await?;
        assert_eq!(retained.id, info.id);
        assert_eq!(retained.libp2p, info.libp2p);
        assert_eq!(peers::bind(&node, role).await?.peer, new);
        restarted.shutdown().await;
    }
    Ok(())
}

#[tokio::test]
async fn test_private_tls_rejects_valid_certificate_from_a_different_enrolled_outer_peer() -> Result
{
    use std::sync::Arc;

    use tokio::io::AsyncReadExt as _;

    let temporary = tempfile::tempdir()?;
    let controller = StateRoot::new(temporary.path().join("controller"));
    let source = StateRoot::new(temporary.path().join("source"));
    let destination = StateRoot::new(temporary.path().join("destination"));
    for root in [&controller, &source, &destination] {
        files::private_directory(root)?;
    }
    let source_peer = Identity::create(&source.peer())?.peer_id();
    let destination_peer = Identity::create(&destination.peer())?.peer_id();
    let controller_address = address()?;
    let source_address = address()?;
    let destination_address = address()?;
    install_peer_profile(
        &controller,
        &profile(
            controller_address.clone(),
            vec![
                permission(source_peer, vec![]),
                permission(destination_peer, vec![]),
            ],
        ),
    )?;
    let controller_peer = Identity::load(&controller.peer())?.peer_id();
    for (root, listen, remote, remote_address) in [
        (
            &source,
            source_address.clone(),
            destination_peer,
            destination_address.clone(),
        ),
        (
            &destination,
            destination_address,
            source_peer,
            source_address,
        ),
    ] {
        install_peer_profile(
            root,
            &profile(
                listen,
                vec![
                    permission(
                        controller_peer,
                        vec![
                            controller_address
                                .clone()
                                .with_p2p(controller_peer)
                                .map_err(|_| "conflicting controller address")?,
                        ],
                    ),
                    permission(
                        remote,
                        vec![
                            remote_address
                                .with_p2p(remote)
                                .map_err(|_| "conflicting remote address")?,
                        ],
                    ),
                ],
            ),
        )?;
    }
    let service = Service::new(
        controller.clone(),
        Authority::isolated(&controller.controller_db())?,
    );
    let endpoint = free_address()?.try_into()?;
    service
        .initialize(NodeId::new(), endpoint, ControlTransport::Libp2p)
        .await?;
    for root in [&source, &destination] {
        let grant = service.token(Role::Worker, 900).await?;
        let file = temporary.path().join("grant.json");
        capsid_host::atomic_json(&file, &grant)?;
        capsid_membership::join(root, private_read(&file)?, None, Role::Worker).await?;
    }
    let source_member = capsid_membership::load_membership(&source, Role::Worker)?;
    let destination_member = capsid_membership::load_membership(&destination, Role::Worker)?;
    let source_network =
        p2p::Network::start(&source, &source_member.cluster, PeerTraffic::Control)?
            .ok_or("missing source runtime")?;
    let mut destination_network = p2p::Network::start(
        &destination,
        &destination_member.cluster,
        PeerTraffic::Control,
    )?
    .ok_or("missing destination runtime")?;
    let route = Ingress::Libp2p {
        version: versions::CLUSTER_PROTOCOL,
        peer: destination_peer,
        connected: true,
    };
    // Both certificates are current enrolled worker credentials. Only the source
    // certificate belongs to the authenticated peer opening this data stream.
    for (member, substituted) in [(&destination_member, true), (&source_member, false)] {
        let mut client = capsid_identity::client(&member.cluster, Some(member.credentials()))?;
        client.alpn_protocols = vec![WorkerProtocol::PrivateService.alpn().to_vec()];
        let name = rustls::pki_types::ServerName::try_from(capsid_identity::worker_name(
            destination_member.node(),
        ))?;
        let shares = Shares::open(destination.clone())?;
        let serving = async {
            let incoming = destination_network
                .incoming
                .recv()
                .await
                .ok_or_else(|| Error::internal("destination runtime closed"))?;
            assert_eq!(incoming.peer, source_peer);
            assert_eq!(incoming.protocol, DATA_PROTOCOL);
            p2p::with_authority(&destination, Role::Worker, incoming.peer, |origin| {
                net::serve_bridged(incoming.stream, |socket| {
                    ingress_server::serve(
                        destination.clone(),
                        socket,
                        None,
                        Some(Serving {
                            calls: CallCounter::default(),
                            shares: shares.clone(),
                            shards: Shards::new(
                                destination.clone(),
                                Arc::new(ReplicaPeers::new(destination.clone())),
                            ),
                            ledgers: Ledgers::new(
                                destination.clone(),
                                Arc::new(SegmentPeers::new(destination.clone())),
                                Arc::new(NoLedgerKeys),
                            ),
                            holders: BlobHolders::new(destination.clone()),
                        }),
                        Some(origin),
                    )
                })
            })
            .await
        };
        let requesting = async {
            let socket = p2p::connect_data(&source, route).await?;
            let mut stream = tokio_rustls::TlsConnector::from(Arc::new(client))
                .connect(name, socket)
                .await?;
            assert!(stream.read_u8().await.is_err());
            Ok::<_, Error>(())
        };
        let (served, requested) = time::timeout(Duration::from_secs(15), async {
            tokio::join!(serving, requesting)
        })
        .await?;
        requested?;
        let error = served
            .err()
            .ok_or("a worker without routes accepted a private connection")?;
        assert_eq!(error.category(), Category::PermissionDenied);
        // The matching peer passes the identity boundary and reaches the
        // destination's routes, which it has none of yet; the substituted
        // credential cannot.
        assert_eq!(
            error.to_string(),
            if substituted {
                "inner credential differs from the authenticated data peer"
            } else {
                "this worker has no private routes yet; it gets them from its controller"
            }
        );
    }
    destination_network.shutdown().await?;
    source_network.shutdown().await?;
    service.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn test_tcp_probe_rejects_retired_peer_binding_without_revoking_its_tls_certificate() -> Result
{
    let temporary = tempfile::tempdir()?;
    let controller = StateRoot::new(temporary.path().join("controller"));
    let node = StateRoot::new(temporary.path().join("worker"));
    let replacement = temporary.path().join("replacement");
    files::private_directory(&controller)?;
    files::private_directory(&node)?;
    let old = Identity::create(&node.peer())?.peer_id();
    let new = Identity::create(&replacement)?.peer_id();
    let listen = address()?;
    install_peer_profile(
        &controller,
        &profile(
            listen.clone(),
            vec![permission(old, vec![]), permission(new, vec![])],
        ),
    )?;
    let control = Identity::load(&controller.peer())?.peer_id();
    install_peer_profile(
        &node,
        &profile(
            address()?,
            vec![permission(
                control,
                vec![
                    listen
                        .with_p2p(control)
                        .map_err(|_| "conflicting controller address")?,
                ],
            )],
        ),
    )?;
    let endpoint = free_address()?.try_into()?;
    let service = Service::new(
        controller.clone(),
        Authority::isolated(&controller.controller_db())?,
    );
    service
        .initialize(NodeId::new(), endpoint, ControlTransport::Tcp)
        .await?;
    let grant = service.token(Role::Worker, 900).await?;
    let file = temporary.path().join("grant.json");
    capsid_host::atomic_json(&file, &grant)?;
    let enrolled = capsid_membership::join(&node, private_read(&file)?, None, Role::Worker).await?;
    let proof = peers::replacement_proof(&node, &replacement, Role::Worker)?;
    service.replace_peer(old, proof).await?;
    let member = capsid_membership::load_membership(&node, Role::Worker)?;
    // Peer replacement retires peer authority. The independently selected TCP
    // control certificate still authenticates this same enrolled node.
    let authenticated: MemberInfo = capsid_cluster_protocol::call(
        &node,
        &member.cluster,
        Some(member.credentials()),
        &AsNode {
            role: Role::Worker,
            request: &IdentityQuery,
        },
    )
    .await?;
    assert_eq!(authenticated.node, enrolled.node);
    assert!(
        capsid_membership::probe(&node, Role::Worker).await.is_err(),
        "probe accepted a retired local peer identity"
    );
    service.shutdown().await;
    Ok(())
}
