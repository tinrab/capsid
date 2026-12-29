use std::{
    error,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU64},
    },
    time::Duration,
};

use capsid_cluster_protocol::{BindRequest, TokenRequest};
use capsid_cluster_registry::Registry;
use capsid_core::{Category, Places, testing::Result};
use capsid_error::Error;
use capsid_host::StateRoot;
use capsid_identity::{Certificate, Credentials, SigningRequest};
use capsid_model::{NodeId, RequestId, cluster::Role, time::UnixMillis};
use rustls::pki_types;
use tokio::{
    io::{self, AsyncReadExt as _, AsyncWriteExt as _},
    task, time,
};
use tokio_rustls::TlsConnector;

use super::{Peer, serve};
use crate::{
    project_api::Slot,
    testing::{Cluster, enrollment},
    transport::{Connection, Lead, Operations, listener::acceptor},
};

fn fixture() -> Result<(tempfile::TempDir, Connection, Certificate, String)> {
    let cluster = Cluster::create()?;
    let directory = StateRoot::new(cluster.path());
    let mut registry = cluster.registry()?;
    let identity = Arc::clone(&registry.identity);
    let current = UnixMillis::now();
    let grant = registry.token(&TokenRequest::new(Role::Worker, 900_000), current)?;
    let key = SigningRequest::generate()?;
    let mut request = enrollment(&grant, NodeId::new(), Role::Worker)?;
    request.csr = key.csr;
    let certificate = registry.enroll(&request, current)?;
    let peer_identity = capsid_p2p::Identity::create(&directory.peer())?;
    let proof = BindRequest::sign(&peer_identity, &certificate.member, RequestId::new())?;
    registry.bind_peer(
        &certificate.member.certificate_sha256,
        Role::Worker,
        &proof,
        current,
    )?;
    let epoch = registry.next_controller_epoch()?;
    drop(registry);
    let Cluster {
        authority, root, ..
    } = cluster;
    let lead = Lead {
        leadership: authority.leadership(),
        leading: AtomicBool::new(true),
        epoch: AtomicU64::new(epoch.get()),
    };
    let connection = Connection {
        lead: Arc::new(lead),
        uploads: Arc::default(),
        clients: Places::default(),
        refusal: None,
        root: Arc::new(directory),
        authority,
        identity,
        operations: Operations::default(),
        epoch,
        execution: Arc::new(OnceLock::new()),
        api: Slot::default(),
        attachments: Arc::default(),
        keyring: Default::default(),
        transport_peer: Some(Peer::new(peer_identity.peer_id())),
        certificate: None,
        taken_in: Arc::default(),
        leading: true,
        leader: None,
        transport_protocol: Some(capsid_cluster_protocol::CONTROL_PROTOCOL),
    };
    Ok((root, connection, certificate, key.key))
}

#[tokio::test]
async fn test_partial_management_request_closes_after_node_revocation() -> Result {
    let (_root, connection, certificate, key) = fixture()?;
    let acceptor = acceptor(&connection.identity.info, connection.authority.signatory())?;
    let config = capsid_identity::client(
        &connection.identity.info,
        Some(Credentials {
            certificate: &certificate.certificate,
            key: &key,
        }),
    )?;
    let endpoint = connection.identity.endpoint.ok_or("missing endpoint")?;
    let name = pki_types::ServerName::IpAddress(endpoint.address().ip().into());
    let (client, server) = io::duplex(4096);
    let serving = serve(server, acceptor, connection.clone());
    let requesting = async {
        let mut stream = TlsConnector::from(Arc::new(config))
            .connect(name, client)
            .await?;
        stream.write_all(b"POST /worker/v1/connect HTTP/1.1\r\nHost: controller\r\nContent-Length: 4096\r\n\r\n{").await?;
        stream.flush().await?;
        let peer = connection
            .transport_peer
            .as_ref()
            .ok_or_else(|| Error::internal("missing test transport"))?;
        time::timeout(Duration::from_secs(2), async {
            while peer.binding.get().is_none() {
                task::yield_now().await;
            }
        })
        .await?;
        Registry::open(&connection.authority, Arc::clone(&connection.identity))?
            .revoke(certificate.member.node, UnixMillis::now())?;
        let mut byte = [0];
        let closed = time::timeout(Duration::from_secs(5), stream.read(&mut byte)).await?;
        assert!(closed.is_err() || matches!(closed, Ok(0)));
        Ok::<_, Box<dyn error::Error>>(())
    };
    let (served, requested) = tokio::join!(serving, requesting);
    requested?;
    assert_eq!(
        served.err().map(|error| error.category()),
        Some(Category::PermissionDenied)
    );
    Ok(())
}
