use std::{
    fs,
    net::SocketAddr,
    os::unix::fs::PermissionsExt,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use capsid_core::testing::Result;
use capsid_identity::Identity;
use capsid_model::{
    NodeId,
    api::{FOLLOWER_HEADER, LEADER_NODE_HEADER},
    cluster::Endpoint,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use tokio_rustls::TlsAcceptor;

use super::{Credentials, Edge, Https, Server, SignIn};
use crate::Client;

async fn controller() -> Result<(NodeId, SocketAddr, String)> {
    let node = NodeId::new();
    let endpoint = Endpoint::try_from("127.0.0.1:7000".parse::<SocketAddr>()?)?;
    let identity = capsid_identity::bootstrap(node, Some(endpoint), UnixMillis::now())?;
    let config = capsid_identity::api_server(&identity, UnixMillis::now())?;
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
    Credentials::new(
        ca,
        servers,
        Some("capsid_token".into()),
        Some("team-a".into()),
    )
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

// A controller of `identity`'s cluster serving `node` that answers every
// request with `reply` and counts the requests it read.
async fn answering(
    identity: &Identity,
    node: NodeId,
    reply: String,
) -> Result<(Server, Arc<AtomicUsize>)> {
    let mut member = identity.clone();
    member.node = node;
    let config = capsid_identity::api_server(&member, UnixMillis::now())?;
    let acceptor = TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let requests = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&requests);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let Ok(mut stream) = acceptor.accept(stream).await else {
                continue;
            };
            let mut request = Vec::new();
            let mut buffer = [0_u8; 4096];
            while let Ok(read) = stream.read(&mut buffer).await {
                if read == 0 {
                    break;
                }
                request.extend_from_slice(&buffer[..read]);
                // Other requests carry a JSON body after the headers.
                if request.ends_with(b"}")
                    || request.starts_with(b"GET") && request.ends_with(b"\r\n\r\n")
                {
                    break;
                }
            }
            counted.fetch_add(1, Ordering::SeqCst);
            let _ = stream.write_all(reply.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
    });
    Ok((
        Server {
            node,
            address: address.to_string(),
        },
        requests,
    ))
}

fn response(status: &str, headers: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n{headers}\r\n{body}",
        body.len()
    )
}

#[tokio::test]
async fn test_a_refused_change_moves_to_the_leader_the_follower_names() -> Result {
    let leader_node = NodeId::new();
    let endpoint = Endpoint::try_from("127.0.0.1:7000".parse::<SocketAddr>()?)?;
    let identity = capsid_identity::bootstrap(leader_node, Some(endpoint), UnixMillis::now())?;
    let refusal = response(
        "503 Service Unavailable",
        &format!("{FOLLOWER_HEADER}: 127.0.0.1:7000\r\n{LEADER_NODE_HEADER}: {leader_node}\r\n"),
        r#"{"failure":"busy","reason":"this controller is not the leader"}"#,
    );
    let (first, first_requests) = answering(&identity, NodeId::new(), refusal.clone()).await?;
    let (second, second_requests) = answering(&identity, NodeId::new(), refusal).await?;
    let (leader, leader_requests) = answering(
        &identity,
        leader_node,
        response("200 OK", "", r#"{"accepted":true}"#),
    )
    .await?;
    let client = Client::https(&credentials(
        identity.info.ca_certificate.clone(),
        vec![first, second, leader],
    ))?;

    let reply: serde_json::Value = client.post("/v1/volumes", &serde_json::json!({})).await?;
    assert_eq!(reply["accepted"], true);
    // The follower in between was skipped, and the leader is kept.
    let _: serde_json::Value = client.post("/v1/volumes", &serde_json::json!({})).await?;
    assert_eq!(first_requests.load(Ordering::SeqCst), 1);
    assert_eq!(second_requests.load(Ordering::SeqCst), 0);
    assert_eq!(leader_requests.load(Ordering::SeqCst), 2);
    Ok(())
}

#[tokio::test]
async fn test_an_upload_finds_the_leader_before_it_streams() -> Result {
    let leader_node = NodeId::new();
    let endpoint = Endpoint::try_from("127.0.0.1:7000".parse::<SocketAddr>()?)?;
    let identity = capsid_identity::bootstrap(leader_node, Some(endpoint), UnixMillis::now())?;
    let healthy = response(
        "200 OK",
        &format!("{FOLLOWER_HEADER}: 127.0.0.1:7000\r\n{LEADER_NODE_HEADER}: {leader_node}\r\n"),
        "{}",
    );
    let (follower, follower_requests) = answering(&identity, NodeId::new(), healthy).await?;
    let (leader, leader_requests) =
        answering(&identity, leader_node, response("200 OK", "", "{}")).await?;
    let client = Client::https(&credentials(
        identity.info.ca_certificate.clone(),
        vec![follower, leader],
    ))?;

    let content = br#"{"a":1}"#;
    let file = tempfile::NamedTempFile::new()?;
    fs::write(file.path(), content)?;
    assert_eq!(
        client.upload_image(file.path()).await?,
        ContentDigest::of(content)
    );
    assert_eq!(follower_requests.load(Ordering::SeqCst), 1);
    assert_eq!(leader_requests.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn test_a_sign_in_file_has_a_provider_in_place_of_a_token() -> Result {
    let directory = tempfile::tempdir()?;
    let servers = vec![Server {
        node: NodeId::new(),
        address: "192.0.2.10:7443".into(),
    }];
    let mut file = Credentials::new("ca".into(), servers, None, None);
    assert!(file.validate().is_err());

    file.sign_in = Some(SignIn {
        provider: Some("corp".into()),
        project: Some("shop".into()),
    });
    let path = directory.path().join("corp.json");
    file.write(&path)?;
    let written = fs::read_to_string(&path)?;
    assert!(!written.contains("\"token\""), "{written}");
    assert_eq!(Credentials::read(&path)?, file);

    // Shared on a wiki, the file is readable by anyone, which a token's
    // credentials may never be.
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644))?;
    assert!(Credentials::read(&path).is_err());
    assert_eq!(Credentials::read_sign_in(&path)?, file);
    Ok(())
}

#[test]
fn test_credentials_name_the_route_to_the_api_or_the_controllers() -> Result {
    let at = |url: &str| Credentials::at(url.into(), Some("capsid_token".into()), None);
    at("https://capsid.example").validate()?;
    at("https://capsid.example/").validate()?;
    assert_eq!(
        Edge::parse("https://capsid.example:8443")?,
        Edge {
            host: "capsid.example".into(),
            port: 8443,
            authority: "capsid.example:8443".into(),
        }
    );
    let usual = Edge::parse("https://capsid.example:443")?;
    assert_eq!(
        (usual.port, usual.authority.as_str()),
        (443, "capsid.example")
    );
    for url in [
        "http://capsid.example",
        "https://capsid.example/v1",
        "https://ana@capsid.example",
        "https://capsid.example/?a=b",
        "capsid.example",
    ] {
        assert!(at(url).validate().is_err(), "{url}");
    }

    let mut both = at("https://capsid.example");
    both.ca_certificate = Some("ca".into());
    assert!(both.validate().is_err());
    let neither = Credentials { url: None, ..both };
    assert!(neither.validate().is_err());
    Ok(())
}
