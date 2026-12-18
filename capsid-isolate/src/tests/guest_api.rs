// The bindings of `env` that go through the guest API, against one that the
// tests answer.

use std::{
    collections::HashMap,
    convert::Infallible,
    future,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use capsid_core::{sync::lock, testing::Result};
use capsid_model::{
    function::Part,
    script::{Limits, LoadedVersion},
};
use futures_util::future::BoxFuture;
use http_body_util::BodyExt as _;
use hyper::{
    Request, Response, StatusCode,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::{net::TcpListener, runtime::Handle, sync::mpsc, time};

use crate::{
    body::{self, Body, Writer},
    executor::{Heap, Pool},
    guest::{Api, Guest},
    tests::{ANSWER_TIMEOUT, HEAP_MIB, body, esm, get, invoke, response, start_on, version},
};

type Handler = dyn Fn(Request<Incoming>) -> BoxFuture<'static, Response<Body>> + Send + Sync;

// Serves the guest API with `answer`, one request a connection, as the
// gateway does.
async fn api(answer: Arc<Handler>) -> Result<SocketAddr> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let answer = Arc::clone(&answer);
            tokio::spawn(async move {
                let service = service_fn(move |request| {
                    let answer = answer(request);
                    async move { Ok::<_, Infallible>(answer.await) }
                });
                let _ = http1::Builder::new()
                    .keep_alive(false)
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    Ok(address)
}

// Runs `code` in a handler of a script that binds a bucket and a function,
// and returns its answer's text, with the pool that its `waitUntil` work runs
// in.
async fn run(api: SocketAddr, code: &str) -> Result<(String, Pool)> {
    let pool = start_on(1, Heap::new(HEAP_MIB), api)?;
    let source = format!("export default {{ async fetch(request, env, ctx) {{ {code} }} }};");
    let base = version(vec![esm("index.js", &source)], Limits::default())?;
    let mut loaded = LoadedVersion::clone(&base);
    loaded.buckets.insert("FILES".to_owned(), "files".parse()?);
    loaded.functions.insert("CHAT".to_owned(), "chat".parse()?);
    let answered = response(invoke(&pool, &Arc::new(loaded), get("/")).await?)?;
    Ok((body(&answered), pool))
}

fn reply(status: StatusCode, body: Body) -> Response<Body> {
    let mut response = Response::new(body);
    *response.status_mut() = status;
    response
}

fn json_reply(value: &Value) -> Response<Body> {
    reply(StatusCode::OK, Body::from(value.to_string()))
}

fn object(status: StatusCode, body: Body) -> Response<Body> {
    let mut response = reply(status, body);
    for (name, value) in [
        ("etag", "\"sha256:aa\""),
        ("content-type", "text/plain"),
        ("last-modified", "Thu, 01 Jan 1970 00:00:00 GMT"),
    ] {
        if let Ok(value) = value.parse() {
            response.headers_mut().insert(name, value);
        }
    }
    response
}

#[tokio::test]
async fn test_an_object_is_read_as_it_arrives() -> Result {
    let (writers, mut opened) = mpsc::unbounded_channel::<Writer>();
    let address = api(Arc::new(move |_| {
        let (writer, reader) = body::channel();
        let _ = writers.send(writer);
        Box::pin(async move { object(StatusCode::OK, Body::stream(reader)) })
    }))
    .await?;
    let script = run(
        address,
        r#"const read = async () => (await env.FILES.get("a.txt")).body.getReader();
            const text = async (reader) => new TextDecoder().decode((await reader.read()).value);
            const left = await read();
            const first = await text(left);
            await left.cancel();
            const broken = await read();
            try { for (;;) await text(broken); }
            catch (error) { return new Response(`${first} ${error.message}`); }"#,
    );
    let server = async {
        let next = time::timeout(ANSWER_TIMEOUT, opened.recv()).await?;
        let left = next.ok_or("no request")?;
        left.write(Bytes::from_static(b"one")).await?;
        // The script cancels it without another piece.
        time::timeout(ANSWER_TIMEOUT, async {
            while !left.left() {
                time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        let broken = opened.recv().await.ok_or("no request")?;
        broken.write(Bytes::from_static(b"two")).await?;
        drop(broken);
        Ok(())
    };
    let (script, server): (_, Result) = tokio::join!(script, server);
    server?;
    let (text, _pool) = script?;
    assert!(
        text.starts_with("one reading a.txt of bucket FILES broke off; it may have been replaced"),
        "{text}"
    );
    Ok(())
}

#[tokio::test]
async fn test_a_bucket_takes_streams() -> Result {
    let stored: Arc<Mutex<Vec<Bytes>>> = Arc::default();
    let seen = Arc::clone(&stored);
    let address = api(Arc::new(move |request| {
        let seen = Arc::clone(&seen);
        Box::pin(async move {
            let put = request.method() == "PUT";
            let whole = request.into_body().collect().await;
            if !put {
                return object(StatusCode::OK, Body::from(b"copied".to_vec()));
            }
            // A body that broke off stores nothing.
            lock(&seen).extend(whole.ok().map(http_body_util::Collected::to_bytes));
            json_reply(&json!({
                "key": "b.txt", "digest": "sha256:aa", "bytes": 1,
                "content_type": "text/plain", "written_at": 0,
            }))
        })
    }))
    .await?;
    let (text, _pool) = run(
        address,
        r#"const pieces = ReadableStream.from(["a", "b"]).pipeThrough(new TextEncoderStream());
        await env.FILES.put("b.txt", pieces);
        await env.FILES.put("b.txt", new Response("response"));
        await env.FILES.put("b.txt", (await env.FILES.get("a.txt")).body);
        const failing = new ReadableStream({
            pull(controller) {
                if (this.sent) throw new Error("no more");
                this.sent = true;
                controller.enqueue(new TextEncoder().encode("part"));
            },
        }, { highWaterMark: 0 });
        try { await env.FILES.put("b.txt", failing); }
        catch (error) { return new Response(error.message); }"#,
    )
    .await?;
    assert_eq!(text, "no more");
    assert_eq!(*lock(&stored), ["ab", "response", "copied"]);
    Ok(())
}

// Bytes as the guest API carries them in JSON.
fn encoded(text: &str) -> Value {
    let part = Part {
        data: text.as_bytes().to_vec(),
    };
    serde_json::to_value(part).unwrap_or_default()["data"].clone()
}

// The last body each route of a function got.
type Asked = Arc<Mutex<HashMap<String, Value>>>;

async fn asked_for(asked: &Asked, route: &str) -> Result {
    time::timeout(ANSWER_TIMEOUT, async {
        while !lock(asked).contains_key(route) {
            time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;
    Ok(())
}

// A function whose calls answer with `pages`, in order, then say nothing; it
// keeps what it was asked, by route.
async fn function(pages: Vec<Value>) -> Result<(SocketAddr, Asked)> {
    let asked = Asked::default();
    let seen = Arc::clone(&asked);
    let pages = Arc::new(Mutex::new(pages.into_iter()));
    let address = api(Arc::new(move |request| {
        let (seen, pages) = (Arc::clone(&seen), Arc::clone(&pages));
        Box::pin(async move {
            let path = request.uri().path().to_owned();
            let route = path.rsplit('/').next().unwrap_or_default().to_owned();
            let read = request.into_body().collect().await;
            let sent = read.map(http_body_util::Collected::to_bytes);
            let value: Value =
                serde_json::from_slice(&sent.unwrap_or_default()).unwrap_or_default();
            let call = value["calls"][0].clone();
            lock(&seen).insert(route.clone(), value.clone());
            let page = match route.as_str() {
                "calls" => json!({ "function": "fn-1", "window": 1 }),
                "stream" => {
                    let next = lock(&pages).next();
                    match next {
                        Some(page) => page,
                        None => future::pending().await,
                    }
                }
                "answers" if call.is_string() => {
                    let mut answers = lock(&pages).next().unwrap_or_default();
                    answers[0]["call"] = call;
                    answers
                }
                "result" => {
                    let parts = ["{\"text\":", "\"in three", " parts\"}"];
                    let index = value["index"]
                        .as_u64()
                        .and_then(|index| usize::try_from(index).ok());
                    let part = index
                        .and_then(|index| parts.get(index))
                        .copied()
                        .unwrap_or_default();
                    json!({ "data": encoded(part) })
                }
                _ => Value::Null,
            };
            json_reply(&page)
        })
    }))
    .await?;
    Ok((address, asked))
}

#[tokio::test]
async fn test_a_function_streams_the_values_it_yields() -> Result {
    let error = json!({ "format": "json", "data": encoded("\"boom\"") });
    let (address, asked) = function(vec![
        json!({ "attempt": "at-1", "offset": 10, "data": encoded("{\"value\": {\"n\"") }),
        json!({ "attempt": "at-1", "offset": 20, "data": encoded(": 1}}\n{\"value\": \"é\"}\n") }),
        json!({
            "attempt": "at-1", "offset": 20,
            "ended": { "call": "c", "outcome": { "kind": "raised", "error": error } },
        }),
    ])
    .await?;
    let (text, _pool) = run(
        address,
        r#"const values = [];
        try { for await (const value of env.CHAT.method("tell").stream("hi", 2)) values.push(value); }
        catch (error) { return Response.json([...values, error.message]); }"#,
    )
    .await?;
    assert_eq!(text, r#"[{"n":1},"é","boom"]"#);
    asked_for(&asked, "answers").await?;
    let asked = lock(&asked);
    let call = &asked["calls"]["calls"][0];
    assert_eq!(call["stream"], true);
    assert_eq!(
        call["input"]["data"],
        encoded(r#"{"args":["hi",2],"kwargs":{},"method":"tell"}"#)
    );
    assert_eq!(asked["stream"]["attempt"], "at-1");
    assert_eq!(asked["stream"]["offset"], 20);
    assert_eq!(asked["answers"]["received"][0], call["id"]);
    Ok(())
}

#[tokio::test]
async fn test_leaving_a_function_s_stream_cancels_the_call() -> Result {
    let (address, asked) = function(vec![
        json!({ "attempt": "at-1", "offset": 10, "data": encoded("{\"value\": 1}\n") }),
    ])
    .await?;
    let (text, _pool) = run(
        address,
        r"for await (const value of env.CHAT.stream()) return new Response(`${value}`);",
    )
    .await?;
    assert_eq!(text, "1");
    asked_for(&asked, "cancel").await?;
    let asked = lock(&asked);
    assert_eq!(
        asked["cancel"]["calls"][0],
        asked["calls"]["calls"][0]["id"]
    );
    Ok(())
}

#[tokio::test]
async fn test_a_large_result_comes_in_parts() -> Result {
    let value = json!({ "format": "json", "parts": ["a", "b", "c"] });
    let (address, _) = function(vec![
        json!([{ "outcome": { "kind": "returned", "value": value } }]),
    ])
    .await?;
    let (text, _pool) = run(
        address,
        r"return new Response((await env.CHAT.call()).text);",
    )
    .await?;
    assert_eq!(text, "in three parts");
    Ok(())
}

#[tokio::test]
async fn test_scripts_leave_connections_for_the_host() -> Result {
    const PLACES: usize = 224;
    let open = Arc::new(AtomicUsize::new(0));
    let (writers, mut opened) = mpsc::unbounded_channel::<Writer>();
    let count = Arc::clone(&open);
    let address = api(Arc::new(move |request| {
        if request.uri().path().ends_with("/scripts") {
            return Box::pin(async { json_reply(&json!([])) });
        }
        count.fetch_add(1, Ordering::SeqCst);
        let (writer, reader) = body::channel();
        let _ = writers.send(writer);
        Box::pin(async move { object(StatusCode::OK, Body::stream(reader)) })
    }))
    .await?;
    let script = run(
        address,
        r#"const gets = [];
            for (let count = 0; count < 225; count++) gets.push(env.FILES.get("a"));
            await Promise.race(gets);
            (await gets[0]).body.cancel();
            await Promise.all(gets);
            return new Response("all");"#,
    );
    let server = async {
        let mut held = Vec::new();
        while held.len() < PLACES {
            let next = time::timeout(ANSWER_TIMEOUT, opened.recv()).await?;
            held.push(next.ok_or("no request")?);
        }
        // The host's own requests take none of the scripts' places.
        let guest = Guest::create(Api::new(address), Handle::current())?;
        let scripts: Value = guest.get("/scripts").await?;
        assert_eq!(scripts, json!([]));
        Ok(held)
    };
    let (script, server): (_, Result<_>) = tokio::join!(script, server);
    let _held = server?;
    let (text, _pool) = script?;
    assert_eq!(text, "all");
    assert_eq!(open.load(Ordering::SeqCst), PLACES + 1);
    Ok(())
}
