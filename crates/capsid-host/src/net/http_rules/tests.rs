use std::{error, time::Duration};

use capsid_core::testing::Result;
use capsid_model::testing::valid_name;
use http_body_util::{BodyExt as _, Empty, Full};
use hyper::{body::Bytes, client::conn::http1 as client, upgrade};
use tokio::{
    io::{self, AsyncReadExt as _, AsyncWriteExt as _, DuplexStream},
    time,
};

use super::*;

const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(10);

// A backend that answers each request with its method, target, and caller.
fn echo(stream: DuplexStream) {
    tokio::spawn(async move {
        let service = service_fn(|request: Request<Incoming>| async move {
            let caller = request
                .headers()
                .get(CALLER_HEADER)
                .and_then(|value| value.to_str().ok())
                .unwrap_or("none")
                .to_owned();
            let body = format!("{} {} {caller}", request.method(), request.uri());
            Ok::<_, Infallible>(Response::new(Full::new(Bytes::from(body))))
        });
        http1::Builder::new()
            .serve_connection(TokioIo::new(stream), service)
            .await
    });
}

fn policy() -> Result<Policy> {
    Ok(Policy {
        rules: vec![HttpRule::parse_flag("api:8080 GET /v1/*")?],
        caller: Identity {
            project: None,
            instance: "web-0".parse()?,
            workload: Some(valid_name("web")),
        },
    })
}

// Starts the filter between a client pipe and an echo backend.
fn filtered() -> Result<DuplexStream> {
    let (client, filter_client) = io::duplex(64 * 1024);
    let (filter_backend, backend) = io::duplex(64 * 1024);
    echo(backend);
    let policy = policy()?;
    tokio::spawn(serve_rules(filter_client, filter_backend, policy));
    Ok(client)
}

async fn send(
    sender: &mut SendRequest<Empty<Bytes>>,
    method: Method,
    target: &str,
) -> Result<(StatusCode, String)> {
    let request = Request::builder()
        .method(method)
        .uri(target)
        .header(header::HOST, "api")
        .header(CALLER_HEADER, "workload/forged")
        .body(Empty::new())?;
    let response = sender.send_request(request).await?;
    let status = response.status();
    let body = response.into_body().collect().await?.to_bytes();
    Ok((status, String::from_utf8(body.to_vec())?))
}

#[tokio::test]
async fn test_rules_admit_matching_requests_and_name_the_caller() -> Result {
    time::timeout(EXCHANGE_TIMEOUT, async {
        let (mut sender, connection) = client::Builder::new()
            .handshake::<_, Empty<Bytes>>(TokioIo::new(filtered()?))
            .await?;
        tokio::spawn(connection);
        assert_eq!(
            send(&mut sender, Method::GET, "/v1/orders?all=1").await?,
            (StatusCode::OK, "GET /v1/orders?all=1 workload/web".into())
        );
        assert_eq!(
            send(&mut sender, Method::GET, "/v1/%7Euser").await?,
            (StatusCode::OK, "GET /v1/~user workload/web".into())
        );
        assert_eq!(
            send(&mut sender, Method::POST, "/v1/orders").await?.0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            send(&mut sender, Method::GET, "/admin").await?.0,
            StatusCode::FORBIDDEN
        );
        for target in ["/v1/%2e%2e/admin", "/v1//x", "/v1/%2fadmin"] {
            assert_eq!(
                send(&mut sender, Method::GET, target).await?.0,
                StatusCode::BAD_REQUEST,
                "{target}"
            );
        }
        Ok::<_, Box<dyn error::Error>>(())
    })
    .await?
}

#[tokio::test]
async fn test_absolute_form_and_connect_never_reach_the_backend() -> Result {
    time::timeout(EXCHANGE_TIMEOUT, async {
        for request in [
            "GET http://admin/v1/orders HTTP/1.1\r\nHost: admin\r\nConnection: close\r\n\r\n",
            "CONNECT admin:443 HTTP/1.1\r\nHost: admin:443\r\nConnection: close\r\n\r\n",
        ] {
            let mut client = filtered()?;
            client.write_all(request.as_bytes()).await?;
            let mut response = String::new();
            client.read_to_string(&mut response).await?;
            assert!(response.starts_with("HTTP/1.1 400"), "{response}");
        }
        Ok::<_, Box<dyn error::Error>>(())
    })
    .await?
}

// A backend that switches every request to an echo of the raw bytes.
fn switching(stream: DuplexStream) {
    tokio::spawn(async move {
        let service = service_fn(|mut request: Request<Incoming>| async move {
            let upgrade = upgrade::on(&mut request);
            tokio::spawn(async move {
                if let Ok(upgraded) = upgrade.await {
                    let (mut reader, mut writer) = io::split(TokioIo::new(upgraded));
                    let _ = io::copy(&mut reader, &mut writer).await;
                }
            });
            let mut response = Response::new(Full::new(Bytes::new()));
            *response.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
            response
                .headers_mut()
                .insert(header::UPGRADE, HeaderValue::from_static("echo"));
            response
                .headers_mut()
                .insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
            Ok::<_, Infallible>(response)
        });
        http1::Builder::new()
            .serve_connection(TokioIo::new(stream), service)
            .with_upgrades()
            .await
    });
}

#[tokio::test]
async fn test_only_a_rule_with_upgrade_admits_an_upgrade_and_splices_it() -> Result {
    time::timeout(EXCHANGE_TIMEOUT, async {
        for allowed in [false, true] {
            let (client, filter_client) = io::duplex(64 * 1024);
            let (filter_backend, backend) = io::duplex(64 * 1024);
            switching(backend);
            let mut policy = policy()?;
            policy.rules[0].upgrade = allowed;
            tokio::spawn(serve_rules(filter_client, filter_backend, policy));
            let (mut sender, connection) = client::Builder::new()
                .handshake::<_, Empty<Bytes>>(TokioIo::new(client))
                .await?;
            tokio::spawn(connection.with_upgrades());
            let request = Request::builder()
                .uri("/v1/stream")
                .header(header::HOST, "api")
                .header(header::CONNECTION, "upgrade")
                .header(header::UPGRADE, "echo")
                .body(Empty::new())?;
            let mut response = sender.send_request(request).await?;
            if !allowed {
                assert_eq!(response.status(), StatusCode::FORBIDDEN);
                continue;
            }

            assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
            let mut upgraded = TokioIo::new(upgrade::on(&mut response).await?);
            upgraded.write_all(b"ping").await?;
            let mut echoed = [0; 4];
            upgraded.read_exact(&mut echoed).await?;
            assert_eq!(&echoed, b"ping");
        }
        Ok::<_, Box<dyn error::Error>>(())
    })
    .await?
}
