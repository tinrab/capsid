use std::{convert::Infallible, sync::Arc};

use axum::body::{self, Body};
use capsid_client::{Attachment, Client, Connect, Handoff};
use capsid_core::{Category, testing};
use capsid_error::Error;
use capsid_model::api::{PROJECT_HEADER, route};
use clap::Parser as _;
use http::{Request, Response, StatusCode, header};
use http_body_util::Full;
use hyper::{
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use rmcp::model::CallToolResult;
use tokio::io;

use super::{
    RunLine, exec::Tail, fork_names, input, read_reply, remote, reply, request_id, run_line, step,
};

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

fn text(result: &CallToolResult) -> &str {
    match result.content.first().and_then(|content| content.as_text()) {
        Some(text) => &text.text,
        None => panic!("a tool answers with one text block"),
    }
}

#[test]
fn test_a_failure_is_the_failure_body_marked_as_an_error() -> testing::Result {
    let failed = reply::<()>(Err(Error::not_found("instance box not found")));
    assert_eq!(failed.is_error, Some(true));
    let body: serde_json::Value = serde_json::from_str(text(&failed))?;
    assert_eq!(body["failure"], "not_found");
    assert!(
        body["reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("box"))
    );

    let answered = reply(Ok(serde_json::json!({ "bytes": 3 })));
    assert_eq!(answered.is_error, Some(false));
    assert_eq!(text(&answered), r#"{"bytes":3}"#);
    Ok(())
}

#[test]
fn test_a_tail_keeps_the_last_64_kib_and_counts_the_rest() {
    let mut tail = Tail::default();
    tail.push(&vec![b'a'; 40 * 1024]);
    tail.push(&vec![b'b'; 40 * 1024]);
    let kept = tail.text();
    assert_eq!(kept.len(), 64 * 1024);
    assert!(kept.ends_with(&"b".repeat(40 * 1024)));
    assert!(kept.starts_with(&"a".repeat(24 * 1024)));
    let mut short = Tail::default();
    short.push(b"done\n");
    assert_eq!(short.text(), "done\n");
}

#[test]
fn test_a_read_is_text_when_it_is_utf8_and_base64_otherwise() {
    let text = read_reply("héllo".as_bytes().to_vec(), true);
    assert_eq!(
        (text.encoding, text.content.as_str(), text.bytes),
        ("text", "héllo", 6)
    );
    let binary = read_reply(vec![0xff, 0x00, 0x01], false);
    assert_eq!(
        (binary.encoding, binary.content.as_str()),
        ("base64", "/wAB")
    );
    assert!(!binary.end);
}

#[test]
fn test_steps_of_a_call_have_their_own_ids_that_a_retry_repeats() -> testing::Result {
    let request = request_id(Some("6f1c1f0a-4c4e-4a0e-9c1b-2d7f6b0d1e11"))?;
    assert_ne!(step(request, 1), step(request, 2));
    assert_ne!(step(request, 1), request);
    assert_eq!(step(request, 3), step(request, 3));
    let names = fork_names("box", Some(2), request)?;
    let names: Vec<String> = names.iter().map(ToString::to_string).collect();
    assert_eq!(names, ["box-6f1c1f0a-1", "box-6f1c1f0a-2"]);
    assert_eq!(fork_names("box", None, request)?.len(), 1);
    assert_eq!(
        fork_names("box", Some(0), request)
            .map(|_| ())
            .map_err(|error| error.category()),
        Err(Category::InvalidInput)
    );
    assert_eq!(
        request_id(Some("not a uuid"))
            .map(|_| ())
            .map_err(|error| error.category()),
        Err(Category::InvalidInput)
    );
    Ok(())
}

#[test]
fn test_a_run_tool_call_is_the_command_line_of_a_detached_run() -> testing::Result {
    let request = request_id(None)?;
    let run = input::Run {
        image: "docker.io/library/python:3.13-slim".into(),
        name: Some("box".into()),
        command: vec!["sleep".into(), "infinity".into()],
        entrypoint: None,
        env: vec!["MODE=test".into()],
        workdir: Some("/work".into()),
        user: None,
        cpus: Some(2),
        memory_mib: Some(1024),
        writable_mib: None,
        request_id: None,
    };
    let line = run_line(run, request);
    assert_eq!(
        line[line.len() - 4..],
        [
            "docker.io/library/python:3.13-slim",
            "--",
            "sleep",
            "infinity"
        ]
    );
    RunLine::try_parse_from(&line)?;
    Ok(())
}
