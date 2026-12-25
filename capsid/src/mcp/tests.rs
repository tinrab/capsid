use std::{convert::Infallible, sync::Arc};

use axum::body::{self, Body};
use capsid_client::{Attachment, Client, Connect, Handoff};
use capsid_core::testing;
use capsid_model::api::{PROJECT_HEADER, route};
use http::{Request, Response, StatusCode, header};
use http_body_util::Full;
use hyper::{
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use tokio::io;

use super::remote;

// An API that lists no sandboxes to the bearer `secret` in project `web`,
// and refuses anyone else.
struct FakeApi;

impl Connect for FakeApi {
    fn connect(&self) -> Handoff<'_, Attachment> {
        let (near, far) = io::duplex(64 * 1024);
        tokio::spawn(async move {
            let service = service_fn(|request: Request<Incoming>| async move {
                let header = |name: &str| {
                    request
                        .headers()
                        .get(name)
                        .and_then(|value| value.to_str().ok())
                        .map(str::to_owned)
                };
                let allowed = request.uri().path() == route::INSTANCES
                    && header(header::AUTHORIZATION.as_str()).as_deref() == Some("Bearer secret")
                    && header(PROJECT_HEADER).as_deref() == Some("web");
                let (status, body) = if allowed {
                    (StatusCode::OK, "[]")
                } else {
                    (
                        StatusCode::UNAUTHORIZED,
                        r#"{"failure":"unauthenticated","reason":"no"}"#,
                    )
                };
                Ok::<_, Infallible>(
                    Response::builder()
                        .status(status)
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Full::new(Bytes::from_static(body.as_bytes())))
                        .unwrap_or_default(),
                )
            });
            let _ = http1::Builder::new()
                .serve_connection(TokioIo::new(far), service)
                .await;
        });
        Box::pin(async move { Ok(Box::new(near) as Attachment) })
    }
}

async fn list_over_http(token: &str) -> testing::Result<serde_json::Value> {
    let call = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": { "name": "sandbox_list", "arguments": {} },
    });
    let mut request = Request::post(route::MCP)
        .header(header::HOST, "capsid.example")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json, text/event-stream")
        .body(Body::from(serde_json::to_vec(&call)?))?;
    let client = Client::connected(Arc::new(FakeApi), token.to_owned(), Some("web".into()));
    request.extensions_mut().insert(client);
    let response = remote::tools().serve(request).await;
    let status = response.status();
    let bytes = body::to_bytes(response.into_body(), 1024 * 1024).await?;
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    Ok(serde_json::from_slice(&bytes)?)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_tool_over_http_acts_with_the_requests_bearer_and_project() -> testing::Result {
    let answer = list_over_http("secret").await?;
    assert_eq!(answer["result"]["isError"], false, "{answer}");
    assert_eq!(answer["result"]["content"][0]["text"], "[]", "{answer}");

    let refused = list_over_http("other").await?;
    assert_eq!(refused["result"]["isError"], true, "{refused}");
    let body: serde_json::Value = serde_json::from_str(
        refused["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or_default(),
    )?;
    assert_eq!(body["failure"], "unauthenticated");
    Ok(())
}
