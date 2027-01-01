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
use serde_json::{Value, json};
use tokio::io;

use super::{Tools, remote};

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

// The text of a tool's result over HTTP, and whether it is a failure.
async fn call(
    token: &str,
    query: &str,
    tool: &str,
    arguments: Value,
) -> testing::Result<(Value, bool)> {
    let call = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": { "name": tool, "arguments": arguments },
    });
    let mut request = Request::post(format!("{}{query}", route::MCP))
        .header(header::HOST, "capsid.example")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json, text/event-stream")
        .body(Body::from(serde_json::to_vec(&call)?))?;
    let client = Client::connected(Arc::new(FakeApi), token.to_owned(), Some("web".into()));
    request.extensions_mut().insert(client);
    let response = remote::tools().serve(request).await;
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = body::to_bytes(response.into_body(), 1024 * 1024).await?;
    let answer: Value = serde_json::from_slice(&bytes)?;
    let result = &answer["result"];
    let text = result["content"][0]["text"].as_str().unwrap_or_default();
    Ok((serde_json::from_str(text)?, result["isError"] == true))
}

// Clients ask the person before a tool that may change something, and run those
// that only read side by side.
#[test]
fn test_every_tool_says_what_it_does_to_the_world() {
    for tool in Tools::tool_router().list_all() {
        let hints = tool.annotations.as_ref().is_some_and(|hints| {
            hints.read_only_hint.is_some()
                && hints.destructive_hint.is_some()
                && hints.idempotent_hint.is_some()
                && hints.open_world_hint.is_some()
        });
        assert!(tool.title.is_some() && hints, "{}", tool.name);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_tool_over_http_acts_with_the_requests_bearer_and_project() -> testing::Result {
    let listed = call("secret", "", "sandbox_list", json!({})).await?;
    assert_eq!(listed, (json!([]), false));

    let (body, refused) = call("other", "", "sandbox_list", json!({})).await?;
    assert!(refused && body["failure"] == "unauthenticated", "{body}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_only_the_servers_url_gives_a_browser_a_network() -> testing::Result {
    let start = async |query, arguments| -> testing::Result<Value> {
        let (body, failed) = call("secret", query, "browser_start", arguments).await?;
        assert!(failed, "{body}");
        Ok(body["failure"].clone())
    };
    let named = json!({ "name": "reader" });
    assert_eq!(start("", named.clone()).await?, "permission_denied");
    assert_eq!(
        start("?egress=none", named.clone()).await?,
        "permission_denied"
    );
    assert_eq!(
        start("?network=public", named.clone()).await?,
        "invalid_input"
    );
    // The fake API refuses whatever the tool asks of it next.
    assert_eq!(start("?egress=public", named).await?, "unauthenticated");
    Ok(())
}
