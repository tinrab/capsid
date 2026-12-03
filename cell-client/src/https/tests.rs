use std::{net::SocketAddr, sync::Arc};

use cell_model::{NodeId, cluster::Endpoint, time::UnixMillis};
use tokio::{io::AsyncWriteExt, net::TcpListener};
use tokio_rustls::TlsAcceptor;

use super::{Credentials, Https, Server};
use crate::testing::Result;

async fn controller() -> Result<(NodeId, SocketAddr, String)> {
    let node = NodeId::new();
    let endpoint = Endpoint::try_from("127.0.0.1:7000".parse::<SocketAddr>()?)?;
    let identity = cell_identity::bootstrap(node, endpoint, UnixMillis::now())?;
    let config = cell_identity::api_server(&identity, UnixMillis::now())?;
    let acceptor = TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            if let Ok(mut stream) = acceptor.accept(stream).await {
                let _ = stream.shutdown().await;
            }
        }
    });
    Ok((node, address, identity.info.ca_certificate))
}

fn credentials(ca: String, servers: Vec<Server>) -> Credentials {
    Credentials::create(ca, servers, "cell_token".into(), Some("team-a".into()))
}

#[tokio::test]
async fn test_the_client_accepts_only_the_controller_its_credentials_name() -> Result {
    let (node, address, ca) = controller().await?;
    let right = Https::create(&credentials(
        ca.clone(),
        vec![Server {
            node,
            address: address.to_string(),
        }],
    ))?;
    right.connect().await?;
    let wrong = Https::create(&credentials(
        ca,
        vec![Server {
            node: NodeId::new(),
            address: address.to_string(),
        }],
    ))?;
    assert!(wrong.connect().await.is_err());
    Ok(())
}

#[tokio::test]
async fn test_another_clusters_ca_is_refused_and_a_dead_server_is_skipped() -> Result {
    let (node, address, _) = controller().await?;
    let (_, _, other_ca) = controller().await?;
    let foreign = Https::create(&credentials(
        other_ca,
        vec![Server {
            node,
            address: address.to_string(),
        }],
    ))?;
    assert!(foreign.connect().await.is_err());
    let (live, live_address, live_ca) = controller().await?;
    let dead = TcpListener::bind("127.0.0.1:0").await?.local_addr()?;
    let https = Https::create(&credentials(
        live_ca,
        vec![
            Server {
                node: NodeId::new(),
                address: dead.to_string(),
            },
            Server {
                node: live,
                address: live_address.to_string(),
            },
        ],
    ))?;
    https.connect().await?;
    Ok(())
}
