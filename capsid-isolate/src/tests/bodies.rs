// Bodies that stream through a script over real connections: from its client
// to it, from it to its client, and from the servers it calls.

use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use capsid_core::testing::Result;
use capsid_model::script::{Limits, SCRIPT_HEADER};
use hyper::body::Bytes;
use reqwest::{Method, RequestBuilder, Response};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    time,
};

use crate::{
    body::{self, Body},
    executor::Breach,
    invocation::{Answer, Event, HttpRequest},
    server,
    tests::{
        ANSWER_TIMEOUT, Unexpected,
        durables::{Host, host},
        esm, get, invoke, pool, response, version,
    },
};

// Long enough to see that something has not happened.
const QUIET_DELAY: Duration = Duration::from_millis(150);

// A host whose control port listens on loopback, and its client.
struct Served {
    address: String,

    client: reqwest::Client,

    _host: Host,
}

async fn serve(handler: &str) -> Result<Served> {
    let host = host(&format!(
        "export class Room {{}}\nexport default {{ {handler} }};"
    ))?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = format!("http://{}", listener.local_addr()?);
    tokio::spawn(server::serve(listener, Arc::clone(&host.catalog)));
    Ok(Served {
        address,
        client: reqwest::Client::builder()
            .no_proxy()
            .tls_certs_only([])
            .build()?,
        _host: host,
    })
}

impl Served {
    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        self.client
            .request(method, format!("{}{path}", self.address))
            .header(SCRIPT_HEADER, "test")
    }

    async fn get(&self, path: &str) -> Result<Response> {
        let sent = self.request(Method::GET, path).send();
        Ok(time::timeout(ANSWER_TIMEOUT, sent).await??)
    }
}

async fn piece(response: &mut Response) -> Result<Option<String>> {
    let piece = time::timeout(ANSWER_TIMEOUT, response.chunk()).await??;
    Ok(piece.map(|piece| String::from_utf8_lossy(&piece).into_owned()))
}

// A server whose only response streams what the test sends it, and that
// reports the requests it gets and each connection its client closes.
struct Upstream {
    url: String,

    pieces: mpsc::UnboundedSender<&'static str>,

    seen: mpsc::UnboundedReceiver<String>,
}

impl Upstream {
    async fn start() -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let (pieces, waiting) = mpsc::unbounded_channel();
        let (report, seen) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut waiting = Some(waiting);
            while let Ok((stream, _)) = listener.accept().await {
                let pieces = waiting.take();
                tokio::spawn(stream_pieces(stream, pieces, report.clone()));
            }
        });
        Ok(Self { url, pieces, seen })
    }

    async fn seen(&mut self) -> Result<String> {
        let seen = time::timeout(ANSWER_TIMEOUT, self.seen.recv()).await?;
        Ok(seen.ok_or("the upstream stopped")?)
    }
}

// Answers one request: the first connection with the test's pieces, a later
// one with an empty body.
async fn stream_pieces(
    mut stream: TcpStream,
    pieces: Option<mpsc::UnboundedReceiver<&'static str>>,
    report: mpsc::UnboundedSender<String>,
) -> io::Result<()> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(stream.read_u8().await?);
    }
    let head = String::from_utf8_lossy(&head);
    let _ = report.send(head.lines().next().unwrap_or_default().to_owned());
    let Some(mut pieces) = pieces else {
        stream
            .write_all(b"HTTP/1.1 204 No Content\r\nconnection: close\r\n\r\n")
            .await?;
        return Ok(());
    };
    let mut end = [0];
    let mut answered = false;
    loop {
        tokio::select! {
            read = stream.read(&mut end) => {
                if matches!(read, Ok(0) | Err(_)) {
                    let _ = report.send("closed".to_owned());
                    return Ok(());
                }
            }
            piece = pieces.recv() => {
                if !answered {
                    stream.write_all(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n").await?;
                    answered = true;
                }
                let piece = piece.unwrap_or_default();
                stream.write_all(format!("{:x}\r\n{piece}\r\n", piece.len()).as_bytes()).await?;
            }
        }
    }
}

#[tokio::test]
async fn test_a_fetched_body_reaches_the_client_piece_by_piece() -> Result {
    let mut upstream = Upstream::start().await?;
    let served = serve(&format!(
        r#"async fetch() {{
            const response = await fetch("{}/events");
            const upper = new TransformStream({{
                transform(chunk, controller) {{ controller.enqueue(chunk.toUpperCase()); }},
            }});
            return new Response(
                response.body
                    .pipeThrough(new TextDecoderStream())
                    .pipeThrough(upper)
                    .pipeThrough(new TextEncoderStream()),
            );
        }}"#,
        upstream.url
    ))
    .await?;
    upstream.pieces.send("one")?;
    let mut response = served.get("/").await?;
    assert_eq!(upstream.seen().await?, "GET /events HTTP/1.1");
    assert_eq!(piece(&mut response).await?.as_deref(), Some("ONE"));
    upstream.pieces.send("two")?;
    assert_eq!(piece(&mut response).await?.as_deref(), Some("TWO"));
    upstream.pieces.send("")?;
    assert_eq!(piece(&mut response).await?, None);
    Ok(())
}

#[tokio::test]
async fn test_a_client_that_leaves_cancels_what_its_answer_reads() -> Result {
    let mut upstream = Upstream::start().await?;
    let served = serve(&format!(
        r#"async fetch(request, env, ctx) {{
            ctx.waitUntil((async () => {{
                await new Promise((resolve) => request.signal.addEventListener("abort", resolve));
                await new Promise((resolve) => setTimeout(resolve, 5));
                await fetch("{0}/after?" + request.signal.reason.name);
            }})());
            return fetch("{0}/events");
        }}"#,
        upstream.url
    ))
    .await?;
    upstream.pieces.send("one")?;
    let mut response = served.get("/").await?;
    assert_eq!(piece(&mut response).await?.as_deref(), Some("one"));
    assert_eq!(upstream.seen().await?, "GET /events HTTP/1.1");
    // The upstream is silent meanwhile, so nothing is written to the client.
    drop(response);
    assert_eq!(upstream.seen().await?, "closed");
    assert_eq!(upstream.seen().await?, "GET /after?AbortError HTTP/1.1");
    Ok(())
}

#[tokio::test]
async fn test_a_client_that_leaves_before_the_answer_aborts_the_signal() -> Result {
    let mut upstream = Upstream::start().await?;
    let served = serve(&format!(
        r#"async fetch(request) {{
            try {{ await fetch("{0}/slow", {{ signal: request.signal }}); }}
            catch (error) {{ await fetch("{0}/caught?" + error.name); }}
            return new Response(new ReadableStream({{}}));
        }}"#,
        upstream.url
    ))
    .await?;
    let request = served.request(Method::GET, "/");
    let sent = tokio::spawn(async move { request.send().await });
    assert_eq!(upstream.seen().await?, "GET /slow HTTP/1.1");
    sent.abort();
    assert_eq!(upstream.seen().await?, "closed");
    assert_eq!(upstream.seen().await?, "GET /caught?AbortError HTTP/1.1");
    Ok(())
}

#[tokio::test]
async fn test_an_abort_ends_a_request_and_a_body() -> Result {
    let mut upstream = Upstream::start().await?;
    let served = serve(&format!(
        r#"async fetch(request) {{
            const controller = new AbortController();
            const response = await fetch("{}/events", {{ signal: controller.signal }});
            const reader = response.body.getReader();
            const first = new TextDecoder().decode((await reader.read()).value);
            const next = reader.read();
            controller.abort(new Error("enough"));
            try {{ await next; }} catch (error) {{ return new Response(`${{first}} ${{error.message}}`); }}
        }}"#,
        upstream.url
    ))
    .await?;
    upstream.pieces.send("one")?;
    let mut response = served.get("/").await?;
    assert_eq!(piece(&mut response).await?.as_deref(), Some("one enough"));
    assert_eq!(upstream.seen().await?, "GET /events HTTP/1.1");
    assert_eq!(upstream.seen().await?, "closed");
    Ok(())
}

#[tokio::test]
async fn test_a_broken_stream_never_looks_whole() -> Result {
    let served = serve(
        r#"fetch(request) {
            const { pathname } = new URL(request.url);
            let count = 0;
            return new Response(new ReadableStream({
                async pull(controller) {
                    if (++count <= 2) return controller.enqueue(new TextEncoder().encode(`${count}`));
                    await new Promise((resolve) => setTimeout(resolve, 20));
                    if (pathname === "/throws") throw new Error("boom");
                    if (pathname === "/text") return controller.enqueue("text");
                    for (;;) {}
                },
            }));
        }"#,
    )
    .await?;
    for path in ["/throws", "/text", "/spins"] {
        let response = served.get(path).await?;
        assert_eq!(response.status(), 200);
        let mut response = response;
        assert_eq!(piece(&mut response).await?.as_deref(), Some("1"), "{path}");
        assert_eq!(piece(&mut response).await?.as_deref(), Some("2"), "{path}");
        assert!(piece(&mut response).await.is_err(), "{path} ended whole");
    }
    Ok(())
}

#[tokio::test]
async fn test_an_answer_outlives_an_unread_request() -> Result {
    let served = serve(
        r#"fetch(request) {
            return new Response("no thanks", { status: 400 });
        }"#,
    )
    .await?;
    let response = served
        .request(Method::POST, "/")
        .body(vec![7; 16 << 20])
        .send()
        .await?;
    assert_eq!(response.status(), 400);
    assert_eq!(response.text().await?, "no thanks");
    Ok(())
}

#[tokio::test]
async fn test_bodies_pass_through_a_script_both_ways() -> Result {
    let served = serve(&format!(
        r#"async fetch(request) {{
            const {{ origin, pathname }} = new URL(request.url);
            switch (pathname) {{
                case "/count": {{
                    let bytes = 0;
                    for await (const piece of request.body) bytes += piece.length;
                    return new Response(`${{bytes}}`);
                }}
                case "/echo":
                    return new Response(request.body);
                case "/whole":
                    try {{ return new Response(await request.text()); }}
                    catch (error) {{ return new Response(error.message); }}
                case "/upload": {{
                    const body = ReadableStream.from(["a", "b", "c"]).pipeThrough(new TextEncoderStream());
                    return fetch(`${{origin}}/echo`, {{
                        method: "PUT",
                        headers: {{ "{SCRIPT_HEADER}": "test" }},
                        body,
                    }});
                }}
                case "/failed": {{
                    const body = new ReadableStream({{ pull() {{ throw new Error("no more"); }} }});
                    try {{
                        await fetch(`${{origin}}/count`, {{
                            method: "PUT", headers: {{ "{SCRIPT_HEADER}": "test" }}, body,
                        }});
                    }} catch (error) {{ return new Response(error.message); }}
                }}
                case "/clone": {{
                    const copy = request.clone();
                    return new Response(`${{await request.text()}} ${{await copy.text()}}`);
                }}
            }}
        }}"#
    ))
    .await?;
    let large = vec![b'x'; 33 << 20];
    let post = async |path: &str, body: Vec<u8>| -> Result<Bytes> {
        let sent = served.request(Method::POST, path).body(body).send();
        Ok(time::timeout(ANSWER_TIMEOUT, sent).await??.bytes().await?)
    };
    assert_eq!(
        post("/count", large.clone()).await?,
        large.len().to_string()
    );
    assert_eq!(
        post("/echo", large[..2 << 20].to_vec()).await?,
        large[..2 << 20]
    );
    assert_eq!(
        post("/whole", large).await?,
        "the body is larger than 33554432 bytes; read it as a stream"
    );
    assert_eq!(post("/upload", Vec::new()).await?, "abc");
    assert_eq!(post("/failed", Vec::new()).await?, "no more");
    assert_eq!(post("/clone", b"both".to_vec()).await?, "both both");
    Ok(())
}

#[tokio::test]
async fn test_a_script_names_the_length_of_what_it_streams() -> Result {
    let served = serve(
        r#"fetch(request) {
            const { pathname } = new URL(request.url);
            const body = ReadableStream.from(["hel", "lo"]).pipeThrough(new TextEncoderStream());
            return new Response(body, {
                headers: { "content-length": pathname === "/short" ? "9" : "5" },
            });
        }"#,
    )
    .await?;
    let response = served.get("/").await?;
    assert_eq!(response.content_length(), Some(5));
    assert_eq!(response.text().await?, "hello");
    assert!(served.get("/short").await?.text().await.is_err());
    let head = served.request(Method::HEAD, "/").send().await?;
    assert_eq!(head.headers()["content-length"], "5");
    Ok(())
}

#[tokio::test]
async fn test_an_unread_small_body_gives_its_connection_back() -> Result {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = Arc::clone(&connections);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            accepted.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut last = [0; 4];
                while let Ok(byte) = stream.read_u8().await {
                    last.rotate_left(1);
                    last[3] = byte;
                    if &last == b"\r\n\r\n" {
                        let answer = b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\nsmall";
                        let _ = stream.write_all(answer).await;
                    }
                }
            });
        }
    });
    let served = serve(&format!(
        r#"async fetch() {{
            for (let count = 0; count < 5; count++) {{
                const {{ ok }} = await fetch("{url}");
                await new Promise((resolve) => setTimeout(resolve, 20));
            }}
            return new Response("done");
        }}"#
    ))
    .await?;
    assert_eq!(served.get("/").await?.text().await?, "done");
    assert_eq!(connections.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn test_a_stream_has_its_own_time() -> Result {
    let pool = pool()?;
    let limits = Limits {
        wall_ms: 100,
        stream_ms: 1000,
        wait_until_ms: 1000,
        ..Limits::default()
    };
    let version = version(
        vec![esm(
            "index.js",
            r#"const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
            const bytes = (text) => new TextEncoder().encode(text);
            let finished = false;
            export default {
                fetch(request, env, ctx) {
                    const { pathname } = new URL(request.url);
                    if (pathname === "/finished") return new Response(`${finished}`);
                    let count = 0;
                    const body = new ReadableStream({
                        async pull(controller) {
                            await sleep(pathname === "/endless" ? 50 : 300);
                            controller.enqueue(bytes("x"));
                            if (++count === 2 && pathname === "/timely") {
                                controller.close();
                                ctx.waitUntil(sleep(700).then(() => { finished = true; }));
                            }
                        },
                    });
                    return new Response(body);
                },
            };"#,
        )],
        limits,
    )?;
    let streamed = async |path: &str| -> Result<Result<Bytes, body::BodyError>> {
        let answered = response(invoke(&pool, &version, get(path)).await?)?;
        Ok(time::timeout(ANSWER_TIMEOUT, answered.body.collect()).await?)
    };
    assert_eq!(streamed("/timely").await??, "xx");
    assert!(streamed("/endless").await?.is_err());
    time::sleep(QUIET_DELAY).await;
    assert_eq!(streamed("/finished").await??, "true");
    Ok(())
}

#[tokio::test]
async fn test_a_write_waits_for_the_piece_before_it() -> Result {
    let (writer, reader) = body::channel();
    writer.write(Bytes::from_static(b"a")).await?;
    let waiting = writer.clone();
    let second = tokio::spawn(async move { waiting.write(Bytes::from_static(b"b")).await });
    time::sleep(QUIET_DELAY).await;
    assert!(!second.is_finished());
    let read = tokio::spawn(Body::stream(reader).collect());
    second.await??;
    writer.end().await?;
    assert!(!writer.left());
    assert_eq!(read.await??, "ab");

    let (writer, reader) = body::channel();
    writer.write(Bytes::from_static(b"a")).await?;
    drop(writer);
    assert!(Body::stream(reader).collect().await.is_err());

    let (writer, reader) = body::channel();
    drop(reader);
    assert!(writer.left());
    assert!(writer.end().await.is_err());
    Ok(())
}

#[tokio::test]
async fn test_a_body_that_was_read_is_not_sent() -> Result {
    let answer = invoke(
        &pool()?,
        &version(
            vec![esm(
                "index.js",
                r#"export default { async fetch() {
                    const response = new Response("read");
                    await response.text();
                    return response;
                } };"#,
            )],
            Limits::default(),
        )?,
        get("/"),
    )
    .await?;
    if !matches!(answer, Answer::Failed) {
        return Err(Unexpected("a used body was sent").into());
    }
    Ok(())
}

#[tokio::test]
async fn test_a_script_that_keeps_its_pieces_breaks_its_memory_limit() -> Result {
    let pool = pool()?;
    let limits = Limits {
        memory_mib: 32,
        ..Limits::default()
    };
    let version = version(
        vec![esm(
            "index.js",
            r#"const pieces = (count) => new ReadableStream({
                async pull(controller) {
                    await new Promise((resolve) => setTimeout(resolve, 0));
                    controller.enqueue(new Uint8Array(1 << 20).fill(1));
                    if (--count === 0) controller.close();
                },
            });
            export default {
                async fetch(request) {
                    const { pathname } = new URL(request.url);
                    const kept = [];
                    let bytes = 0;
                    for await (const piece of request.body ?? pieces(400)) {
                        bytes += piece.length;
                        if (pathname !== "/") kept.push(piece);
                    }
                    return new Response(`${bytes >> 20}`);
                },
            };"#,
        )],
        limits,
    )?;
    let passed = response(invoke(&pool, &version, get("/")).await?)?;
    assert_eq!(passed.body.collect().await?, "400");
    assert!(matches!(
        invoke(&pool, &version, get("/keep")).await?,
        Answer::Exceeded(Breach::Memory)
    ));

    // The pieces that the host hands over count too.
    let (writer, reader) = body::channel();
    tokio::spawn(async move { while writer.write(Bytes::from(vec![1; 1 << 20])).await.is_ok() {} });
    let sent = Event::Fetch(HttpRequest {
        method: "POST".to_owned(),
        url: "http://scripts.example/keep".to_owned(),
        headers: Vec::new(),
        body: Body::stream(reader),
    });
    let answer = time::timeout(ANSWER_TIMEOUT, invoke(&pool, &version, sent)).await??;
    assert!(matches!(answer, Answer::Exceeded(Breach::Memory)));
    Ok(())
}
