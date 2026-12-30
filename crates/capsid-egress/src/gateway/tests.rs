use std::{collections::BTreeMap, net::Ipv4Addr, sync::Mutex};

use capsid_core::testing::Result;
use capsid_identity::{gateway_ca, project_ca::Root};
use capsid_model::{AttemptId, time::UnixMillis};
use hickory_resolver::proto::{
    op::{Message, MessageType},
    rr::{RData, Record as DnsRecord, rdata::A},
};
use rustls::{ClientConfig, RootCertStore, crypto::aws_lc_rs, pki_types::ServerName};
use serde_json::json;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::UdpSocket,
    task::JoinHandle,
};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use zeroize::Zeroizing;

use super::*;
use crate::{
    access::Policy,
    lease::{Credential, Portion},
};

const HOST: &str = "api.example.com";

struct Leader {
    root: Root,

    terms: Arc<Mutex<(u64, Terms)>>,

    left: Mutex<u64>,
}

impl Authority for Leader {
    fn ask(&self, ask: Ask) -> impl Future<Output = crate::Result<Answer>> + Send {
        future::ready(self.answer(ask))
    }
}

impl Leader {
    fn answer(&self, ask: Ask) -> crate::Result<Answer> {
        Ok(match ask {
            Ask::Lease { known, .. } => {
                let (number, terms) = &*lock(&self.terms);
                let version = ContentDigest::of(&number.to_be_bytes());
                let terms = (known.as_ref() != Some(&version)).then(|| Box::new(terms.clone()));
                Answer::Lease {
                    version,
                    terms,
                    unseen: false,
                }
            }
            Ask::Take(asked) => {
                let mut left = lock(&self.left);
                let requests = asked.requests.min(left.div_ceil(2));
                *left -= requests;
                Answer::Taken(Portion { requests, bytes: 0 })
            }
            Ask::GiveBack(_) => Answer::GivenBack,
            Ask::Certify { host, request } => Answer::Certificate(gateway_ca::sign(
                &self.root.certificate,
                &self.root.key,
                host.as_str(),
                &request,
                UnixMillis::now(),
            )?),
        })
    }
}

fn terms(policy: serde_json::Value) -> Result<Terms> {
    let policy: Policy = serde_json::from_value(policy)?;
    let secrets = policy
        .secret_names()
        .map(|name| {
            let value = Zeroizing::new(format!("value-of-{name}\n"));
            (name.clone(), Credential::new(value))
        })
        .collect::<BTreeMap<_, _>>();
    Ok(Terms {
        policy,
        secrets,
        certificate: None,
    })
}

fn trusting(root: &Root) -> Result<ClientConfig> {
    let mut roots = RootCertStore::empty();
    for certificate in capsid_identity::certificates(&root.certificate)? {
        roots.add(certificate)?;
    }
    let provider = Arc::new(aws_lc_rs::default_provider());
    Ok(ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth())
}

// A name server that knows only this host.
async fn name_server() -> Result<SocketAddrV4> {
    let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let address = SocketAddrV4::new(Ipv4Addr::LOCALHOST, socket.local_addr()?.port());
    tokio::spawn(async move {
        let mut buffer = [0; 1024];
        while let Ok((length, from)) = socket.recv_from(&mut buffer).await {
            let Ok(mut message) = Message::from_vec(&buffer[..length]) else {
                continue;
            };
            message.metadata.message_type = MessageType::Response;
            message.add_answer(DnsRecord::from_rdata(
                message.queries[0].name().clone(),
                5,
                RData::A(A(Ipv4Addr::LOCALHOST)),
            ));
            let _ = socket
                .send_to(&message.to_vec().unwrap_or_default(), from)
                .await;
        }
    });
    Ok(address)
}

struct Fixture {
    gateway: Arc<Gateway<Leader>>,

    terms: Arc<Mutex<(u64, Terms)>>,

    trust: ClientConfig,
}

impl Fixture {
    async fn create(policy: serde_json::Value, outside: &Root, left: u64) -> Result<Self> {
        let root = gateway_ca::generate_root(UnixMillis::now())?;
        let trust = trusting(&root)?;
        let terms = Arc::new(Mutex::new((1, terms(policy)?)));
        let leader = Leader {
            root,
            terms: Arc::clone(&terms),
            left: Mutex::new(left),
        };
        let resolver = Resolver::create(name_server().await?, Vec::new(), Default::default())?;
        let owner = Owner {
            instance: InstanceId::new(),
            attempt: AttemptId::new(),
        };
        let mut gateway = Arc::try_unwrap(Gateway::create(leader, resolver, owner).await?)
            .map_err(|_| "somebody else holds the gateway")?;
        gateway.connector = Connector::with(trusting(outside)?);
        let gateway = Arc::new(gateway);
        let renewed = Arc::clone(&gateway);
        tokio::spawn(async move {
            tokio::join!(
                renewed.renew(),
                renewed.allowance.supply(&renewed.authority),
            )
        });
        Ok(Self {
            gateway,
            terms,
            trust,
        })
    }

    async fn connect(&self, port: u16) -> Result<(TcpStream, JoinHandle<crate::Result<()>>)> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let program = TcpStream::connect(listener.local_addr()?).await?;
        let (stream, _) = listener.accept().await?;
        let to = Destination {
            host: HOST.parse()?,
            port: port.try_into()?,
        };
        let carrying = tokio::spawn(Arc::clone(&self.gateway).carry(stream, to));
        Ok((program, carrying))
    }

    async fn ask(&self, port: u16, request: &str) -> Result<String> {
        let (program, _carrying) = self.connect(port).await?;
        let mut stream = TlsConnector::from(Arc::new(self.trust.clone()))
            .connect(ServerName::try_from(HOST)?, program)
            .await?;
        stream.write_all(request.as_bytes()).await?;
        let mut answer = Vec::new();
        // The gateway may end a connection without TLS's own farewell.
        let _ = stream.read_to_end(&mut answer).await;
        Ok(String::from_utf8(answer)?)
    }
}

// A server over TLS that answers each connection with the head it got.
async fn echo_server(root: &Root) -> Result<u16> {
    let request = gateway_ca::LeafRequest::generate()?;
    let chain = gateway_ca::sign(
        &root.certificate,
        &root.key,
        HOST,
        request.pem(),
        UnixMillis::now(),
    )?;
    let acceptor = TlsAcceptor::from(Arc::new(request.server_config(&chain)?));
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let port = listener.local_addr()?.port();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let Ok(mut stream) = acceptor.accept(stream).await else {
                continue;
            };
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                match stream.read_u8().await {
                    Ok(byte) => head.push(byte),
                    Err(_) => break,
                }
            }
            let answer = format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                head.len()
            );
            let _ = stream.write_all(answer.as_bytes()).await;
            let _ = stream.write_all(&head).await;
            let _ = stream.shutdown().await;
        }
    });
    Ok(port)
}

#[tokio::test]
async fn test_a_host_gets_the_secret_and_nothing_a_program_put_in_its_place() -> Result {
    let outside = gateway_ca::generate_root(UnixMillis::now())?;
    let port = echo_server(&outside).await?;
    let fixture = Fixture::create(
        json!({"reach": [], "secrets": [
            {"secret": "key", "host": HOST, "port": port, "paths": ["/v1/*"]},
        ]}),
        &outside,
        0,
    )
    .await?;
    let request = |target: &str, host: &str, more: &str| {
        format!(
            "GET {target} HTTP/1.1\r\nhost: {host}\r\nauthorization: Bearer mine\r\nx-api-key: mine\r\n{more}connection: close\r\n\r\n"
        )
    };
    let host = format!("{HOST}:{port}");
    let answer = fixture
        .ask(port, &request("/v1/models?a=1", &host, ""))
        .await?;
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    assert!(answer.contains("GET /v1/models?a=1 HTTP/1.1"), "{answer}");
    assert!(
        answer.contains("authorization: Bearer value-of-key\r\n"),
        "{answer}"
    );
    assert!(!answer.contains("mine"), "{answer}");
    for (request, status) in [
        (request("/v1/models", "other.example.com", ""), "421"),
        (request("/v1/models", HOST, ""), "421"),
        (request("/v2/models", &host, ""), "403"),
        (request("/v1/%2e%2e/v2", &host, ""), "403"),
        (
            request("/v1/models", &host, "x-http-method-override: DELETE\r\n"),
            "403",
        ),
    ] {
        let answer = fixture.ask(port, &request).await?;
        assert!(
            answer.starts_with(&format!("HTTP/1.1 {status}")),
            "{request} {answer}"
        );
        assert!(!answer.contains("value-of-key"), "{answer}");
    }
    Ok(())
}

#[tokio::test]
async fn test_a_connection_ends_once_the_policy_takes_its_host_away() -> Result {
    let outside = gateway_ca::generate_root(UnixMillis::now())?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let port = listener.local_addr()?.port();
    let fixture =
        Fixture::create(json!({"reach": [format!("{HOST}:{port}")]}), &outside, 0).await?;
    let (mut program, _carrying) = fixture.connect(port).await?;
    program.write_all(b"hello").await?;
    let (mut host, _) = listener.accept().await?;
    let mut greeting = [0; 5];
    host.read_exact(&mut greeting).await?;
    assert_eq!(&greeting, b"hello");
    *lock(&fixture.terms) = (2, terms(json!({"reach": []}))?);
    assert_eq!(host.read(&mut greeting).await.unwrap_or(0), 0);
    let (mut program, _carrying) = fixture.connect(port).await?;
    assert_eq!(program.read(&mut greeting).await.unwrap_or(0), 0);
    assert_eq!(fixture.gateway.record.seen().refused, 1);
    Ok(())
}

#[tokio::test]
async fn test_a_limit_is_never_passed() -> Result {
    let outside = gateway_ca::generate_root(UnixMillis::now())?;
    let fixture = Fixture::create(
        json!({"reach": [], "limits": {"requests": 20}}),
        &outside,
        20,
    )
    .await?;
    for _ in 0..20 {
        fixture.gateway.allowance.request().await?;
    }
    assert!(fixture.gateway.allowance.request().await.is_err());
    Ok(())
}
