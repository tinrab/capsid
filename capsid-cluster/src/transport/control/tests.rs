use std::{
    error,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU64},
    },
    time::Duration,
};

use capsid_authority::Authority;
use capsid_cluster_protocol::{BindRequest, TokenRequest};
use capsid_cluster_registry::Registry;
use capsid_core::{Category, files, testing::Result};
use capsid_error::Error;
use capsid_host::StateRoot;
use capsid_identity::{Certificate, Credentials, SigningRequest};
use capsid_model::{NodeId, RequestId, cluster::Role, time::UnixMillis};
use rustls::pki_types;
use tokio::{
    io::{self, AsyncReadExt as _, AsyncWriteExt as _},
    sync::oneshot,
    task, time,
};
use tokio_rustls::TlsConnector;

use super::{Peer, bridge, serve};
use crate::{
    controllers::certificate,
    project_api::Slot,
    testing::{enrollment, registry},
    transport::{Connection, Lead, Operations, listener::acceptor},
};

fn fixture() -> Result<(tempfile::TempDir, Connection, Certificate, String)> {
    let root = tempfile::tempdir()?;
    let directory = StateRoot::new(root.path().join("controller"));
    files::private_directory(&directory.cluster())?;
    let controller = Authority::isolated(&directory.controller_db())?;
    let mut registry = registry(&controller)?;
    let identity = Arc::clone(&registry.identity);
    certificate::ensure(&directory, &controller, &identity)?;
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
    let lead = Lead {
        leadership: controller.leadership(),
        leading: AtomicBool::new(true),
        epoch: AtomicU64::new(epoch.get()),
    };
    let connection = Connection {
        lead: Arc::new(lead),
        uploads: Arc::default(),
        clients: Arc::default(),
        refusal: None,
        root: Arc::new(directory),
        authority: controller,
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

#[tokio::test]
async fn test_replaced_peer_closes_an_unpolled_upgraded_stream() -> Result {
    let (root, connection, certificate, _) = fixture()?;
    let peer = connection
        .transport_peer
        .as_ref()
        .ok_or("missing test transport")?;
    peer.arm(
        Registry::open(&connection.authority, Arc::clone(&connection.identity))?
            .binding_for_peer(peer.id, UnixMillis::now())?,
    );
    let replacement = capsid_p2p::Identity::create(&root.path().join("replacement"))?;
    let proof = BindRequest::sign(&replacement, &certificate.member, RequestId::new())?;
    let (mut client, server) = io::duplex(4096);
    let (upgraded, receiver) = oneshot::channel();
    let serving = async {
        tokio::select! {
            result = bridge(server, |socket| async move {
                upgraded.send(socket).map_err(|_| Error::internal("upgrade receiver closed"))?;
                Ok(true)
            }) => result,
            result = peer.monitor(&connection) => result,
        }
    };
    let requesting = async {
        // Retain an upgrade without polling its reads or writes. Fencing must
        // still close the actual peer, rather than wait for this handler.
        let mut held = receiver.await?;
        Registry::open(&connection.authority, Arc::clone(&connection.identity))?.replace_peer(
            peer.id,
            &proof,
            UnixMillis::now(),
        )?;
        let closed = time::timeout(Duration::from_secs(5), client.read_u8()).await?;
        assert!(closed.is_err());
        assert_eq!(held.read(&mut [0]).await?, 0);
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

#[tokio::test]
async fn test_completed_response_drains_without_waiting_for_peer_eof() -> Result {
    let (mut client, server) = io::duplex(32);
    let serving = bridge(server, |mut socket| async move {
        socket.write_all(b"completed response").await?;
        Ok(false)
    });
    let receiving = async {
        let mut bytes = Vec::new();
        client.read_to_end(&mut bytes).await?;
        assert_eq!(bytes, b"completed response");
        Ok::<_, Error>(())
    };
    time::timeout(Duration::from_secs(1), async {
        tokio::try_join!(serving, receiving)
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn test_upgraded_stream_retains_binary_io_and_half_close_after_http_completion() -> Result {
    let (mut client, server) = io::duplex(32);
    let (upgraded, receiver) = oneshot::channel();
    let serving = bridge(server, |socket| async move {
        upgraded
            .send(socket)
            .map_err(|_| Error::internal("upgrade receiver closed"))?;
        Ok(true)
    });
    let transferring = async {
        let mut socket = receiver.await?;
        client.write_all(&[0, 255, 128]).await?;
        client.shutdown().await?;
        let mut bytes = Vec::new();
        socket.read_to_end(&mut bytes).await?;
        assert_eq!(bytes, [0, 255, 128]);
        socket.write_all(&[128, 255, 0]).await?;
        socket.shutdown().await?;
        bytes.clear();
        client.read_to_end(&mut bytes).await?;
        assert_eq!(bytes, [128, 255, 0]);
        Ok::<_, Box<dyn error::Error>>(())
    };
    let (served, transferred) = time::timeout(Duration::from_secs(2), async {
        tokio::join!(serving, transferring)
    })
    .await?;
    served?;
    transferred?;
    Ok(())
}
