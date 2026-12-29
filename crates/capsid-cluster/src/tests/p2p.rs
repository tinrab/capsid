use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

use capsid_authority::Authority;
use capsid_cluster_protocol::{
    AsNode, BULK_PROTOCOL, CONTROL_PROTOCOL, DATA_PROTOCOL, IdentityQuery, TokenRequest,
    WorkerProtocol,
};
use capsid_core::{Category, files, testing::Result};
use capsid_error::Error;
use capsid_host::{StateRoot, net, testing::free_address};
use capsid_identity::{ControlTransport, MemberInfo, private_read};
use capsid_membership::{
    p2p::{self, PeerTraffic, install_peer_profile},
    peers,
};
use capsid_model::{NodeId, cluster::Role, versions};
use capsid_p2p::{Config, Identity, Limits, Multiaddr, Peer, PeerId};
use capsid_placement::node::Ingress;
use tokio::time;

use crate::{Service, ingress_server, testing};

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

// A controller and a node whose peer profiles know each other, with the
// identity that is to replace the node's.
struct Replacement {
    controller: StateRoot,

    node: StateRoot,

    identity: PathBuf,

    control: PeerId,

    old: PeerId,

    new: PeerId,
}

impl Replacement {
    fn create(root: &Path) -> Result<Self> {
        let controller = StateRoot::new(root.join("controller"));
        let node = StateRoot::new(root.join("node"));
        let identity = root.join("replacement");
        files::private_directory(&controller)?;
        files::private_directory(&node)?;
        let old = Identity::create(&node.peer())?.peer_id();
        let new = Identity::create(&identity)?.peer_id();
        let listen = address()?;
        install_peer_profile(
            &controller,
            &profile(
                listen.clone(),
                vec![permission(old, vec![]), permission(new, vec![])],
            ),
        )?;
        let control = Identity::load(&controller.peer())?.peer_id();
        let reached = listen
            .with_p2p(control)
            .map_err(|_| "conflicting control address")?;
        install_peer_profile(
            &node,
            &profile(address()?, vec![permission(control, vec![reached])]),
        )?;
        Ok(Self {
            controller,
            node,
            identity,
            control,
            old,
            new,
        })
    }

    fn service(&self) -> Result<Service> {
        Ok(Service::new(
            self.controller.clone(),
            Authority::isolated(&self.controller.controller_db())?,
        ))
    }
}

#[tokio::test]
async fn test_explicit_activation_preserves_node_history_and_requires_controller_replacement()
-> Result {
    for role in [Role::Worker, Role::Proxy] {
        let temporary = tempfile::tempdir()?;
        let pair = Replacement::create(temporary.path())?;
        let service = pair.service()?;
        let Replacement {
            node,
            identity: replacement,
            control,
            old,
            new,
            ..
        } = pair;
        let endpoint = free_address()?.try_into()?;
        service
            .initialize(NodeId::new(), endpoint, ControlTransport::Libp2p)
            .await?;
        let grant = service.token(TokenRequest::new(role, 900_000)).await?;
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
        assert!(peers::activate(&node, PeerId::random(), &replacement, role).is_err());
        assert!(!node.join("peer-activation.json").exists());
        peers::activate(&node, old, &replacement, role)?;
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
        let grant = service
            .token(TokenRequest::new(Role::Worker, 900_000))
            .await?;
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
    let worker = testing::serving(&destination)?;
    // Both certificates are current enrolled worker credentials. Only the source
    // certificate belongs to the authenticated peer opening this data stream.
    // The matching peer passes the identity boundary and reaches the
    // destination's routes, which it has none of yet, until it is revoked.
    let revoked = format!("worker {} was revoked", source_member.node());
    for (member, cut_off, refusal) in [
        (
            &destination_member,
            false,
            "inner credential differs from the authenticated data peer",
        ),
        (
            &source_member,
            false,
            "this worker has no routes yet; it gets them from its controller",
        ),
        (&source_member, true, revoked.as_str()),
    ] {
        if cut_off {
            testing::table_revoking(source_member.node()).store(&destination)?;
        }

        let mut client = capsid_identity::client(&member.cluster, Some(member.credentials()))?;
        client.alpn_protocols = vec![WorkerProtocol::PrivateService.alpn().to_vec()];
        let name = rustls::pki_types::ServerName::try_from(capsid_identity::worker_name(
            destination_member.node(),
        ))?;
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
                        worker.clone(),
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
            .ok_or("a worker accepted a private connection it has no route for")?;
        assert_eq!(error.category(), Category::PermissionDenied);
        assert_eq!(error.to_string(), refusal);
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
    let pair = Replacement::create(temporary.path())?;
    let endpoint = free_address()?.try_into()?;
    let service = pair.service()?;
    let Replacement {
        node,
        identity: replacement,
        old,
        ..
    } = pair;
    service
        .initialize(NodeId::new(), endpoint, ControlTransport::Tcp)
        .await?;
    let grant = service
        .token(TokenRequest::new(Role::Worker, 900_000))
        .await?;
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
