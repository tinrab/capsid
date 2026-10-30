use crate::versions;
use std::collections::BTreeSet;
use std::io;
use std::net::{Ipv4Addr, TcpListener};

use cell_p2p::{Config, Identity, Limits, Multiaddr, Peer, PeerId};

use super::{BULK_PROTOCOL, CONTROL_PROTOCOL, DATA_PROTOCOL, configure};
use crate::cluster::{self, Role, Service};
use crate::domain::NodeId;

type Result = std::result::Result<(), Box<dyn std::error::Error>>;

fn address() -> io::Result<Multiaddr> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    format!("/ip4/127.0.0.1/tcp/{}", listener.local_addr()?.port())
        .parse()
        .map_err(io::Error::other)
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
        network: "cell-control-tests".into(),
        listen: vec![listen],
        advertise: vec![],
        peers,
        protocols: BTreeSet::new(),
        management: None,
        topics: BTreeSet::new(),
        relays: vec![],
        relay_server: None,
        limits: Limits {
            operation_seconds: 10,
            ..Limits::default()
        },
    }
}

#[tokio::test]
async fn test_independent_control_selection_preserves_peer_data_renewal_and_revocation_without_fallback()
-> Result {
    for control in [
        cluster::ControlTransport::Libp2p,
        cluster::ControlTransport::Tcp,
    ] {
        let temporary = tempfile::tempdir()?;
        let controller = temporary.path().join("controller");
        let worker = temporary.path().join("worker");
        crate::supervisor::private_directory(&controller)?;
        crate::supervisor::private_directory(&worker)?;
        let worker_identity = Identity::create(&worker.join("peer"))?;
        let worker_peer = worker_identity.peer_id();
        let peer_address = address()?;
        configure(
            &controller,
            &profile(peer_address.clone(), vec![permission(worker_peer, vec![])]),
        )?;
        let controller_peer = Identity::load(&controller.join("peer"))?.peer_id();
        configure(
            &worker,
            &profile(
                address()?,
                vec![permission(
                    controller_peer,
                    vec![
                        peer_address
                            .with_p2p(controller_peer)
                            .map_err(|_| io::Error::other("conflicting peer address"))?,
                    ],
                )],
            ),
        )?;
        let service = Service::default();
        let unused_tcp = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let endpoint = unused_tcp.local_addr()?;
        drop(unused_tcp);
        let info = service
            .initialize(&controller, NodeId::new(), endpoint.try_into()?, control)
            .await?;
        assert_eq!(info.libp2p, Some(controller_peer));
        assert_eq!(info.control_transport, control);
        let destination = info.control_destination(info.primary()?)?;
        assert_eq!(
            destination,
            match control {
                cluster::ControlTransport::Tcp => crate::node::Destination::Tcp { endpoint },
                cluster::ControlTransport::Libp2p => crate::node::Destination::Libp2p {
                    peer: controller_peer
                },
            }
        );
        let mut invalid = info.clone();
        invalid.control_transport = cluster::ControlTransport::Libp2p;
        invalid.libp2p = None;
        assert!(invalid.control_destination(info.primary()?).is_err());
        assert_eq!(info.control_destination(info.primary()?)?, destination);
        assert_eq!(
            tokio::net::TcpStream::connect(endpoint).await.is_ok(),
            control == cluster::ControlTransport::Tcp
        );
        let retained = controller.join("cluster/identity.json");
        let bytes = std::fs::read(&retained)?;
        let other = match control {
            cluster::ControlTransport::Tcp => cluster::ControlTransport::Libp2p,
            cluster::ControlTransport::Libp2p => cluster::ControlTransport::Tcp,
        };
        assert!(
            service
                .initialize(
                    &controller,
                    cluster::transport::identity(&controller)?.node,
                    cluster::transport::identity(&controller)?.endpoint,
                    other,
                )
                .await
                .is_err()
        );
        assert_eq!(std::fs::read(retained)?, bytes);
        let grant = service.token(controller.clone(), Role::Worker, 900).await?;
        let grant_file = temporary.path().join("grant.json");
        crate::host::atomic_json(&grant_file, &grant)?;
        let enrolled = cluster::join(&worker, &grant_file, None).await?;
        assert!(!worker.join("peer/peer.sock").exists());
        let bindings = service.peer_bindings(controller.clone()).await?;
        assert_eq!(bindings.len(), 1);
        assert_eq!(bindings[0].node, enrolled.node);
        assert_eq!(bindings[0].peer, worker_peer);
        let reserved = cluster::peers::BindRequest::sign(
            &Identity::load(&controller.join("peer"))?,
            &enrolled,
            crate::domain::RequestId::new(),
        )?;
        assert!(
            service
                .replace_peer(controller.clone(), worker_peer, reserved)
                .await
                .is_err()
        );
        assert_eq!(cluster::probe(&worker).await?.node, enrolled.node);
        let renewed = cluster::renew(&worker).await?;
        assert_eq!(renewed.node, enrolled.node);
        assert_ne!(renewed.certificate_sha256, enrolled.certificate_sha256);
        let bindings = service.peer_bindings(controller.clone()).await?;
        assert_eq!(bindings[0].peer, worker_peer);
        assert_eq!(bindings[0].generation, 2);
        assert_eq!(Identity::load(&worker.join("peer"))?.peer_id(), worker_peer);
        let member = cluster::worker::load_membership(&worker)?;
        let mut network = super::Network::start(&worker, &member.cluster)?
            .ok_or("missing worker peer runtime")?;
        network.require_data()?;
        if control == cluster::ControlTransport::Tcp {
            let closed = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
            let mut unavailable = member.cluster.clone();
            unavailable.controllers = vec![closed.local_addr()?.try_into()?];
            drop(closed);
            // The live peer path must not rescue an unavailable selected TCP endpoint.
            assert!(
                cluster::transport::connect(&unavailable, unavailable.primary()?)
                    .await
                    .is_err()
            );
        }
        let alpn = b"cell-peer-data-test-v1";
        let server = cluster::pki::node_server(
            &member.cluster,
            &member.certificate.certificate,
            &member.key,
            vec![alpn.to_vec()],
        )?;
        let mut client = cluster::pki::client(
            &member.cluster,
            Some((&member.certificate.certificate, &member.key)),
        )?;
        client.alpn_protocols = vec![alpn.to_vec()];
        let name =
            rustls::pki_types::ServerName::try_from(cluster::pki::worker_name(enrolled.node))?;
        let payload = [0, 255, 128, 1, 0, 13, 10, 42];
        let route = crate::node::Ingress::Libp2p {
            version: versions::CLUSTER,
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
                .ok_or_else(|| io::Error::other("worker receiver closed"))?;
            assert!(incoming.management);
            assert_eq!(incoming.peer, controller_peer);
            assert_eq!(incoming.protocol, DATA_PROTOCOL);
            let forwarded = cluster::connectivity::forward(incoming.stream, |socket| async {
                let mut stream = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(server))
                    .accept(socket)
                    .await?;
                let mut bytes = [0; 8];
                stream.read_exact(&mut bytes).await?;
                assert_eq!(bytes, payload);
                stream.write_all(&bytes).await?;
                stream.flush().await?;
                let result = std::future::pending::<io::Result<()>>().await;
                drop(stream);
                result
            });
            super::with_authority(&worker, Role::Worker, incoming.peer, |_| forwarded).await
        };
        let requesting = async {
            use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
            let socket = super::connect_data(&controller, route).await?;
            let mut stream = tokio_rustls::TlsConnector::from(std::sync::Arc::new(client))
                .connect(name, socket)
                .await?;
            assert_eq!(stream.get_ref().1.alpn_protocol(), Some(alpn.as_slice()));
            stream.write_all(&payload).await?;
            stream.flush().await?;
            let mut response = [0; 8];
            stream.read_exact(&mut response).await?;
            assert_eq!(response, payload);
            service.revoke(controller.clone(), enrolled.node).await?;
            assert!(stream.read_u8().await.is_err());
            Ok::<_, io::Error>(())
        };
        let (served, requested) = tokio::time::timeout(std::time::Duration::from_secs(15), async {
            tokio::join!(serving, requesting)
        })
        .await?;
        requested?;
        assert_eq!(
            served.err().map(|error| error.kind()),
            Some(io::ErrorKind::PermissionDenied)
        );
        assert!(cluster::probe(&worker).await.is_err());
        assert!(service.peer_bindings(controller.clone()).await?[0].revoked);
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
    let mut config = super::normalize_profile(&profile(address()?, vec![]))?;
    config
        .management
        .as_mut()
        .ok_or("missing management")?
        .protocols
        .insert("unknown-management-v1".into());
    assert!(configure(root.path(), &config).is_err());
    assert!(!root.path().join("peer").exists());
    Ok(())
}

#[test]
fn test_oversized_peer_profile_fails_before_identity_creation() -> Result {
    let root = tempfile::tempdir()?;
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
    assert!(configure(root.path(), &config).is_err());
    assert!(!root.path().join("peer").exists());
    Ok(())
}

#[test]
fn test_worker_data_preflight_requires_its_control_peer_permission() -> Result {
    let root = tempfile::tempdir()?;
    let controller = Identity::create(&root.path().join("controller"))?.peer_id();
    let worker = root.path().join("worker");
    crate::supervisor::private_directory(&worker)?;
    let mut permission = permission(controller, vec![]);
    permission.protocols.remove(DATA_PROTOCOL);
    configure(&worker, &profile(address()?, vec![permission]))?;
    let mut identity = cluster::pki::bootstrap(NodeId::new(), "127.0.0.1:19000".parse()?)?;
    identity.info.libp2p = Some(controller);
    assert_eq!(
        super::Network::start_data(&worker, &identity.info)
            .err()
            .map(|error| error.kind()),
        Some(io::ErrorKind::InvalidInput)
    );
    assert!(!worker.join("peer/peer.sock").exists());
    Ok(())
}

#[test]
fn test_retained_profile_cannot_disable_control_reservation_before_startup() -> Result {
    let root = tempfile::tempdir()?;
    let controller = Identity::create(&root.path().join("controller"))?.peer_id();
    let worker = root.path().join("worker");
    crate::supervisor::private_directory(&worker)?;
    configure(
        &worker,
        &profile(address()?, vec![permission(controller, vec![])]),
    )?;
    let path = worker.join("peer/config.json");
    let mut config: Config = super::private_read(&path)?;
    config
        .management
        .as_mut()
        .ok_or("missing management profile")?
        .priority_protocols
        .clear();
    crate::host::atomic_json(&path, &config)?;
    let mut identity = cluster::pki::bootstrap(NodeId::new(), "127.0.0.1:19000".parse()?)?;
    identity.info.libp2p = Some(controller);
    assert_eq!(
        super::Network::start(&worker, &identity.info)
            .err()
            .map(|error| error.kind()),
        Some(io::ErrorKind::InvalidInput)
    );
    assert!(!worker.join("peer/peer.sock").exists());
    assert!(!worker.join("peer/control.sock").exists());
    Ok(())
}

#[tokio::test]
async fn test_enrollment_preflight_preserves_key_and_intent_while_correcting_profile() -> Result {
    let temporary = tempfile::tempdir()?;
    let node = temporary.path().join("worker");
    let controller = Identity::create(&temporary.path().join("controller-peer"))?.peer_id();
    let unavailable = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let endpoint = unavailable.local_addr()?.try_into()?;
    drop(unavailable);
    let mut authority = cluster::pki::bootstrap(NodeId::new(), endpoint)?;
    authority.info.libp2p = Some(controller);
    let grant = cluster::Grant {
        cluster: authority.info,
        role: Role::Worker,
        expires_at: cluster::now()? + 900,
        token: "a".repeat(64),
    };
    let file = temporary.path().join("grant.json");
    crate::host::atomic_json(&file, &grant)?;

    let initial = profile(address()?, vec![permission(controller, vec![])]);
    assert!(cluster::join(&node, &file, Some(&initial)).await.is_err());
    let key = std::fs::read(node.join("peer/identity.json"))?;
    let pending = std::fs::read(node.join("enrollment.pending.json"))?;
    assert!(node.join("worker.db").exists());

    let mut invalid = initial.clone();
    invalid.peers[0].protocols.remove(CONTROL_PROTOCOL);
    let retained = std::fs::read(node.join("peer/config.json"))?;
    assert!(cluster::join(&node, &file, Some(&invalid)).await.is_err());
    assert_eq!(std::fs::read(node.join("peer/config.json"))?, retained);
    assert_eq!(std::fs::read(node.join("peer/identity.json"))?, key);
    assert_eq!(
        std::fs::read(node.join("enrollment.pending.json"))?,
        pending
    );

    let mut corrected = initial;
    corrected.limits.connections += 1;
    assert!(cluster::join(&node, &file, Some(&corrected)).await.is_err());
    let expected = super::normalize_profile(&corrected)?;
    let actual: Config = super::private_read(&node.join("peer/config.json"))?;
    assert_eq!(serde_json::to_vec(&actual)?, serde_json::to_vec(&expected)?);
    assert_eq!(std::fs::read(node.join("peer/identity.json"))?, key);
    assert_eq!(
        std::fs::read(node.join("enrollment.pending.json"))?,
        pending
    );
    Ok(())
}

#[tokio::test]
async fn test_invalid_enrollment_profile_has_no_key_journal_or_pending_intent() -> Result {
    let temporary = tempfile::tempdir()?;
    let node = temporary.path().join("worker");
    let controller = Identity::create(&temporary.path().join("controller-peer"))?.peer_id();
    let mut authority = cluster::pki::bootstrap(NodeId::new(), "127.0.0.1:19000".parse()?)?;
    authority.info.libp2p = Some(controller);
    let grant = cluster::Grant {
        cluster: authority.info,
        role: Role::Worker,
        expires_at: cluster::now()? + 900,
        token: "b".repeat(64),
    };
    let file = temporary.path().join("grant.json");
    crate::host::atomic_json(&file, &grant)?;
    let invalid = profile(address()?, vec![]);
    assert!(cluster::join(&node, &file, Some(&invalid)).await.is_err());
    assert!(!node.join("peer/identity.json").exists());
    assert!(!node.join("peer/config.json").exists());
    assert!(!node.join("worker.db").exists());
    assert!(!node.join("enrollment.pending.json").exists());
    Ok(())
}

#[tokio::test]
async fn test_explicit_activation_preserves_node_history_and_requires_controller_replacement()
-> Result {
    use cluster::peers::{self, Activation};
    for role in [Role::Worker, Role::Proxy] {
        let temporary = tempfile::tempdir()?;
        let controller = temporary.path().join("controller");
        let node = temporary.path().join("node");
        crate::supervisor::private_directory(&controller)?;
        crate::supervisor::private_directory(&node)?;
        let old = Identity::create(&node.join("peer"))?.peer_id();
        let replacement = temporary.path().join("replacement");
        let new = Identity::create(&replacement)?.peer_id();
        let listen = address()?;
        configure(
            &controller,
            &profile(
                listen.clone(),
                vec![permission(old, vec![]), permission(new, vec![])],
            ),
        )?;
        let control = Identity::load(&controller.join("peer"))?.peer_id();
        configure(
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
        let service = Service::default();
        let tcp = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let endpoint = tcp.local_addr()?.try_into()?;
        drop(tcp);
        let info = service
            .initialize(
                &controller,
                NodeId::new(),
                endpoint,
                cluster::ControlTransport::Libp2p,
            )
            .await?;
        let grant = service.token(controller.clone(), role, 900).await?;
        let file = temporary.path().join("grant.json");
        crate::host::atomic_json(&file, &grant)?;
        let enrolled = cluster::worker::join_as(&node, &file, None, role).await?;
        let networking = peers::inspect(&node, role).await?;
        assert_eq!(networking["node"], serde_json::json!(enrolled.node));
        assert_eq!(networking["local_peer"], serde_json::json!(old));
        assert_eq!(networking["controller_peer"], serde_json::json!(control));
        assert_eq!(networking["authority_source"], "local_snapshot");
        assert_eq!(networking["runtime"]["available"], false);
        let membership = std::fs::read(node.join("membership.json"))?;
        let profile = std::fs::read(node.join("peer/config.json"))?;
        let original: Config = serde_json::from_slice(&profile)?;
        assert!(peers::activate(&node, PeerId::random(), &replacement, role).is_err());
        assert!(!node.join("peer-activation.json").exists());
        {
            let _running = cluster::worker::lock(&node)?;
            assert!(peers::activate(&node, old, &replacement, role).is_err());
            assert!(peers::configure_profile(&node, &original).is_err());
        }
        {
            let member = cluster::worker::load_membership_as(&node, role)?;
            let network =
                super::Network::start(&node, &member.cluster)?.ok_or("missing runtime")?;
            assert!(peers::activate(&node, old, &replacement, role).is_err());
            assert!(peers::configure_profile(&node, &original).is_err());
            assert!(!node.join("peer-activation.json").exists());
            network.shutdown().await?;
        }
        let mut updated = original.clone();
        updated.limits.connections += 1;
        let reservation = peers::configure_profile(&node, &updated)?;
        assert_eq!(super::memory_reservation(&node)?, Some(reservation));
        let valid = std::fs::read(node.join("peer/config.json"))?;
        updated.peers[0].protocols.remove(CONTROL_PROTOCOL);
        assert!(peers::configure_profile(&node, &updated).is_err());
        assert_eq!(std::fs::read(node.join("peer/config.json"))?, valid);
        peers::configure_profile(&node, &original)?;
        assert_eq!(std::fs::read(node.join("peer/config.json"))?, profile);
        let intent = Activation {
            version: versions::STATE,
            cluster: enrolled.cluster,
            node: enrolled.node,
            role,
            expected: old,
            peer: new,
        };
        crate::host::atomic_json(&node.join("peer-activation.json"), &intent)?;
        let member = cluster::worker::load_membership_as(&node, role)?;
        assert!(super::Network::start(&node, &member.cluster).is_err());
        assert!(!node.join("peer/peer.sock").exists());
        assert_eq!(peers::activate(&node, old, &replacement, role)?, intent);
        assert_eq!(peers::activate(&node, old, &replacement, role)?, intent);
        assert_eq!(Identity::load(&node.join("peer"))?.peer_id(), new);
        assert_eq!(std::fs::read(node.join("membership.json"))?, membership);
        assert_eq!(std::fs::read(node.join("peer/config.json"))?, profile);
        // An installed local key has no authority until an administrator accepts it.
        assert!(peers::bind(&node, role).await.is_err());
        assert!(!node.join("peer/peer.sock").exists());
        let proof = peers::replacement_proof(&node, &replacement, role)?;
        let accepted = service.replace_peer(controller.clone(), old, proof).await?;
        let bound = peers::bind(&node, role).await?;
        assert_eq!(bound.peer, new);
        assert_eq!(bound.node, enrolled.node);
        assert_eq!(bound.generation, accepted.generation);
        assert_eq!(bound.certificate_sha256, enrolled.certificate_sha256);
        assert!(peers::activate(&node, PeerId::random(), &replacement, role).is_err());
        assert_eq!(std::fs::read(node.join("membership.json"))?, membership);
        assert_eq!(std::fs::read(node.join("peer/config.json"))?, profile);
        assert!(!node.join("peer/peer.sock").exists());
        service.shutdown().await;
        let mut controller_profile: Config =
            super::private_read(&controller.join("peer/config.json"))?;
        controller_profile.limits.connections += 1;
        peers::configure_profile(&controller, &controller_profile)?;
        let restarted = Service::default();
        let retained = restarted
            .initialize(
                &controller,
                cluster::transport::identity(&controller)?.node,
                cluster::transport::identity(&controller)?.endpoint,
                cluster::ControlTransport::Libp2p,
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
    let controller = temporary.path().join("controller");
    let source = temporary.path().join("source");
    let destination = temporary.path().join("destination");
    for root in [&controller, &source, &destination] {
        crate::supervisor::private_directory(root)?;
    }
    let source_peer = Identity::create(&source.join("peer"))?.peer_id();
    let destination_peer = Identity::create(&destination.join("peer"))?.peer_id();
    let controller_address = address()?;
    let source_address = address()?;
    let destination_address = address()?;
    configure(
        &controller,
        &profile(
            controller_address.clone(),
            vec![
                permission(source_peer, vec![]),
                permission(destination_peer, vec![]),
            ],
        ),
    )?;
    let controller_peer = Identity::load(&controller.join("peer"))?.peer_id();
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
        configure(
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
    let service = Service::default();
    let tcp = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let endpoint = tcp.local_addr()?.try_into()?;
    drop(tcp);
    service
        .initialize(
            &controller,
            NodeId::new(),
            endpoint,
            cluster::ControlTransport::Libp2p,
        )
        .await?;
    for root in [&source, &destination] {
        let grant = service.token(controller.clone(), Role::Worker, 900).await?;
        let file = temporary.path().join("grant.json");
        crate::host::atomic_json(&file, &grant)?;
        cluster::join(root, &file, None).await?;
    }
    let source_member = cluster::worker::load_membership(&source)?;
    let destination_member = cluster::worker::load_membership(&destination)?;
    let source_network =
        super::Network::start(&source, &source_member.cluster)?.ok_or("missing source runtime")?;
    let mut destination_network = super::Network::start(&destination, &destination_member.cluster)?
        .ok_or("missing destination runtime")?;
    let route = crate::node::Ingress::Libp2p {
        version: versions::CLUSTER,
        peer: destination_peer,
        connected: true,
    };
    // Both certificates are current enrolled worker credentials. Only the source
    // certificate belongs to the authenticated peer opening this data stream.
    for (member, substituted) in [(&destination_member, true), (&source_member, false)] {
        let mut client = cluster::pki::client(
            &member.cluster,
            Some((&member.certificate.certificate, &member.key)),
        )?;
        client.alpn_protocols = vec![cluster::private_services::ALPN.to_vec()];
        let name = rustls::pki_types::ServerName::try_from(cluster::pki::worker_name(
            destination_member.certificate.member.node,
        ))?;
        let serving = async {
            let incoming = destination_network
                .incoming
                .recv()
                .await
                .ok_or_else(|| io::Error::other("destination runtime closed"))?;
            assert_eq!(incoming.peer, source_peer);
            assert_eq!(incoming.protocol, DATA_PROTOCOL);
            super::with_authority(&destination, Role::Worker, incoming.peer, |origin| {
                cluster::connectivity::forward(incoming.stream, |socket| {
                    let (_, current) = tokio::sync::watch::channel(None);
                    cluster::ingress::serve(
                        destination.clone(),
                        socket,
                        None,
                        Some(current),
                        Some(origin),
                    )
                })
            })
            .await
        };
        let requesting = async {
            let socket = super::connect_data(&source, route).await?;
            let mut stream = tokio_rustls::TlsConnector::from(Arc::new(client))
                .connect(name, socket)
                .await?;
            assert!(stream.read_u8().await.is_err());
            Ok::<_, io::Error>(())
        };
        let (served, requested) = tokio::time::timeout(std::time::Duration::from_secs(15), async {
            tokio::join!(serving, requesting)
        })
        .await?;
        requested?;
        let error = served
            .err()
            .ok_or("disconnected private service accepted")?;
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        // The matching peer passes the identity boundary and reaches ordinary
        // private-service session admission; the substituted credential cannot.
        assert_eq!(
            error.to_string(),
            if substituted {
                "inner credential differs from the authenticated data peer"
            } else {
                "private destination worker is disconnected"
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
    let controller = temporary.path().join("controller");
    let node = temporary.path().join("worker");
    let replacement = temporary.path().join("replacement");
    crate::supervisor::private_directory(&controller)?;
    crate::supervisor::private_directory(&node)?;
    let old = Identity::create(&node.join("peer"))?.peer_id();
    let new = Identity::create(&replacement)?.peer_id();
    let listen = address()?;
    configure(
        &controller,
        &profile(
            listen.clone(),
            vec![permission(old, vec![]), permission(new, vec![])],
        ),
    )?;
    let control = Identity::load(&controller.join("peer"))?.peer_id();
    configure(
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
    let tcp = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let endpoint = tcp.local_addr()?.try_into()?;
    drop(tcp);
    let service = Service::default();
    service
        .initialize(
            &controller,
            NodeId::new(),
            endpoint,
            cluster::ControlTransport::Tcp,
        )
        .await?;
    let grant = service.token(controller.clone(), Role::Worker, 900).await?;
    let file = temporary.path().join("grant.json");
    crate::host::atomic_json(&file, &grant)?;
    let enrolled = cluster::join(&node, &file, None).await?;
    let proof = cluster::peers::replacement_proof(&node, &replacement, Role::Worker)?;
    service.replace_peer(controller.clone(), old, proof).await?;
    let member = cluster::worker::load_membership(&node)?;
    // Peer replacement retires peer authority. The independently selected TCP
    // control certificate still authenticates this same enrolled node.
    let authenticated: cluster::MemberInfo = cluster::transport::request(
        &member.cluster,
        Some((&member.certificate.certificate, &member.key)),
        axum::http::Method::GET,
        "/worker/v1/identity",
        &(),
    )
    .await?;
    assert_eq!(authenticated.node, enrolled.node);
    assert!(
        cluster::probe(&node).await.is_err(),
        "probe accepted a retired local peer identity"
    );
    service.shutdown().await;
    Ok(())
}
