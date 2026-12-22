mod bodies;
mod durables;
mod gates;
mod guest_api;
mod sockets;
mod streams;

use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};

use capsid_core::testing::Result;
use capsid_model::{
    CustomObjectId, KindId, ProjectId, event,
    kind::CustomObject,
    script::{Limits, LoadedVersion, Module, ModuleKind},
    time::UnixMillis,
};
use capsid_protocol::{ContentDigest, guest::LOOPBACK};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpListener,
    sync::{mpsc, oneshot},
    time,
};

use crate::{
    body::Body,
    executor::{Breach, Durables, Heap, Job, LoadError, MAX_TIMERS, Pool},
    guest::Api,
    invocation::{Answer, Event, HttpRequest, HttpResponse},
    tests::durables::Memory,
};

const ANSWER_TIMEOUT: Duration = Duration::from_secs(30);

const HEAP_MIB: u64 = 4096;

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct Unexpected(&'static str);

fn esm(name: &str, source: &str) -> Module {
    Module {
        name: name.to_owned(),
        kind: ModuleKind::of(name).unwrap_or(ModuleKind::Text),
        source: source.to_owned(),
    }
}

fn version(modules: Vec<Module>, limits: Limits) -> Result<Arc<LoadedVersion>> {
    let mut digest = String::new();
    for module in &modules {
        digest.push_str(&module.name);
        digest.push_str(&module.source);
    }
    let mut env = BTreeMap::new();
    env.insert("GREETING".to_owned(), "hello".to_owned());
    Ok(Arc::new(LoadedVersion {
        id: ContentDigest::of(digest.as_bytes()),
        script: "test".parse()?,
        main: "index.js".to_owned(),
        modules,
        env,
        durables: BTreeMap::new(),
        buckets: BTreeMap::new(),
        kms: BTreeMap::new(),
        ca: BTreeMap::new(),
        functions: BTreeMap::new(),
        ledgers: BTreeMap::new(),
        sandboxes: false,
        events: BTreeSet::new(),
        limits,
    }))
}

fn get(path: &str) -> Event {
    Event::Fetch(HttpRequest {
        method: "GET".to_owned(),
        url: format!("http://scripts.example{path}"),
        headers: vec![("accept".to_owned(), "text/plain".to_owned())],
        body: Body::default(),
    })
}

async fn invoke(pool: &Pool, version: &Arc<LoadedVersion>, event: Event) -> Result<Answer> {
    let (reply, answer) = oneshot::channel();
    pool.submit(Job::Invoke {
        version: Arc::clone(version),
        event,
        reply,
    })?;
    Ok(time::timeout(ANSWER_TIMEOUT, answer).await??)
}

async fn respond(pool: &Pool, source: &str, path: &str) -> Result<HttpResponse> {
    let version = version(vec![esm("index.js", source)], Limits::default())?;
    response(invoke(pool, &version, get(path)).await?)
}

fn response(answer: Answer) -> Result<HttpResponse> {
    match answer {
        Answer::Response(response) => Ok(response),
        Answer::Failed => Err(Unexpected("the handler threw").into()),
        Answer::Unloadable(error) => Err(error.into()),
        Answer::Exceeded(breach) => Err(Unexpected(breach.describe()).into()),
        Answer::Completed => Err(Unexpected("no response").into()),
        Answer::TimedOut => Err(Unexpected("timed out").into()),
        Answer::Reset(reason) | Answer::Full(reason) | Answer::Unavailable(reason) => {
            Err(reason.into())
        }
    }
}

fn body(response: &HttpResponse) -> String {
    match &response.body {
        Body::Whole(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        Body::Stream(_) => "a stream".to_owned(),
    }
}

// A pool whose scripts use no durables.
fn start(executors: usize, heap: Heap) -> Result<Pool> {
    start_on(executors, heap, LOOPBACK.into())
}

// The same with the guest API at `api`.
fn start_on(executors: usize, heap: Heap, api: SocketAddr) -> Result<Pool> {
    crate::install_tls();
    let (calls, _) = mpsc::unbounded_channel();
    let (alarms, _) = mpsc::unbounded_channel();
    Ok(Pool::start(
        executors,
        heap,
        Durables {
            root: env::temp_dir().join("capsid-isolate-tests-without-durables"),
            committer: Arc::new(Memory::default()),
            calls,
            sockets: Arc::default(),
            alarms,
            api: Api::new(api),
        },
    )?)
}

fn pool() -> Result<Pool> {
    start(2, Heap::new(HEAP_MIB))
}

#[tokio::test]
async fn test_a_fetch_handler_answers_with_its_response() -> Result {
    let pool = pool()?;
    let response = respond(
        &pool,
        r#"export default {
            async fetch(request, env) {
                const url = new URL(request.url);
                return new Response(`${env.GREETING} ${url.pathname} ${request.headers.get("accept")}`, {
                    status: 201,
                    headers: { "x-answer": "42" },
                });
            },
        };"#,
        "/path?q=1",
    )
    .await?;
    assert_eq!(response.status, 201);
    assert_eq!(body(&response), "hello /path text/plain");
    assert!(
        response
            .headers
            .contains(&("x-answer".to_owned(), "42".to_owned()))
    );
    Ok(())
}

#[tokio::test]
async fn test_the_runtime_provides_the_web_apis() -> Result {
    let pool = pool()?;
    let response = respond(
        &pool,
        r#"export default {
            async fetch() {
                const checks = [];
                const check = (name, ok) => { if (!ok) checks.push(name); };
                const url = new URL("https://example.com/a/b?x=1#h");
                url.searchParams.append("y", "2 3");
                check("url", url.href === "https://example.com/a/b?x=1&y=2+3#h");
                check("relative", new URL("../c", "https://example.com/a/b").href === "https://example.com/c");
                check("params", new URLSearchParams({ a: "1", b: "x y" }).toString() === "a=1&b=x+y");
                const bytes = new TextEncoder().encode("héllo");
                check("encode", bytes.length === 6);
                check("decode", new TextDecoder().decode(bytes) === "héllo");
                check("base64", btoa("hello") === "aGVsbG8=" && atob("aGVsbG8=") === "hello");
                const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode("abc")));
                check("digest", digest[0] === 0xba && digest[31] === 0xad);
                check("uuid", /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(crypto.randomUUID()));
                check("random", crypto.getRandomValues(new Uint8Array(16)).length === 16);
                const clone = structuredClone({ a: [1, { b: 2 }], d: new Date(0), m: new Map([[1, 2]]) });
                check("clone", clone.a[1].b === 2 && clone.d.getTime() === 0 && clone.m.get(1) === 2);
                const headers = new Headers([["Set-Cookie", "a=1"], ["set-cookie", "b=2"], ["X-A", "1"]]);
                check("headers", headers.getSetCookie().length === 2 && headers.get("x-a") === "1");
                const order = [];
                await new Promise((resolve) => {
                    setTimeout(() => { order.push("late"); resolve(); }, 20);
                    setTimeout(() => order.push("early"), 5);
                    queueMicrotask(() => order.push("micro"));
                });
                check("timers", order.join() === "micro,early,late");
                const controller = new AbortController();
                controller.abort();
                check("abort", controller.signal.aborted && controller.signal.reason.name === "AbortError");
                const request = new Request("https://example.com", { method: "post", body: "{\"a\":1}" });
                check("request", request.method === "POST" && (await request.json()).a === 1);
                const json = Response.json({ ok: true });
                check("json", json.headers.get("content-type") === "application/json" && (await json.json()).ok);
                let evaluated = false;
                try { eval("1"); evaluated = true; } catch {}
                check("eval", !evaluated);
                return new Response(checks.join(","));
            },
        };"#,
        "/",
    )
    .await?;
    assert_eq!(body(&response), "");
    Ok(())
}

#[tokio::test]
async fn test_a_cleared_timer_frees_its_place() -> Result {
    let pool = pool()?;
    let source = format!(
        r#"export default {{
            async fetch() {{
                for (let count = 0; count <= {MAX_TIMERS}; count++)
                    clearTimeout(setTimeout(() => {{}}, 30_000));
                let ticks = 0;
                await new Promise((resolve) => {{
                    const id = setInterval(() => {{
                        ticks++;
                        clearInterval(id);
                        setTimeout(resolve, 20);
                    }}, 1);
                }});
                return new Response(`${{ticks}}`);
            }},
        }};"#
    );
    assert_eq!(body(&respond(&pool, &source, "/").await?), "1");
    Ok(())
}

#[tokio::test]
async fn test_modules_import_each_other_by_relative_path() -> Result {
    let pool = pool()?;
    let version = version(
        vec![
            esm(
                "index.js",
                r#"import { greet } from "./lib/greet.js";
                import config from "./config.json";
                import banner from "./banner.txt";
                export default {
                    fetch() { return new Response(`${greet(config.name)} ${banner.trim()}`); },
                };"#,
            ),
            esm(
                "lib/greet.js",
                r#"import { suffix } from "../suffix.js";
                export const greet = (name) => `hi ${name}${suffix}`;"#,
            ),
            esm("suffix.js", r#"export const suffix = "!";"#),
            esm("config.json", r#"{ "name": "capsid" }"#),
            esm("banner.txt", "banner\n"),
        ],
        Limits::default(),
    )?;
    let Answer::Response(response) = invoke(&pool, &version, get("/")).await? else {
        return Err(Unexpected("no response").into());
    };
    assert_eq!(body(&response), "hi capsid! banner");
    Ok(())
}

#[tokio::test]
async fn test_a_bare_import_fails_the_load() -> Result {
    let pool = pool()?;
    let version = version(
        vec![esm(
            "index.js",
            r#"import _ from "lodash"; export default { fetch() { return new Response(""); } };"#,
        )],
        Limits::default(),
    )?;
    let Answer::Unloadable(error) = invoke(&pool, &version, get("/")).await? else {
        return Err(Unexpected("the version loaded").into());
    };
    assert!(
        error.to_string().contains("cannot import lodash"),
        "{error}"
    );
    Ok(())
}

#[tokio::test]
async fn test_an_exception_fails_the_invocation() -> Result {
    let pool = pool()?;
    let version = version(
        vec![esm(
            "index.js",
            r#"export default { fetch() { throw new Error("boom"); } };"#,
        )],
        Limits::default(),
    )?;
    assert!(matches!(
        invoke(&pool, &version, get("/")).await?,
        Answer::Failed
    ));
    let Answer::Failed = invoke(&pool, &version, get("/")).await? else {
        return Err(Unexpected("the isolate did not survive the exception").into());
    };
    Ok(())
}

#[tokio::test]
async fn test_a_busy_loop_exceeds_the_cpu_limit() -> Result {
    let pool = pool()?;
    let limits = Limits {
        cpu_ms: 50,
        ..Limits::default()
    };
    let version = version(
        vec![esm(
            "index.js",
            r#"export default { fetch(request) {
                if (new URL(request.url).pathname === "/spin") { for (;;) {} }
                return new Response("fine");
            } };"#,
        )],
        limits,
    )?;
    assert!(matches!(
        invoke(&pool, &version, get("/spin")).await?,
        Answer::Exceeded(Breach::Cpu)
    ));
    let Answer::Response(response) = invoke(&pool, &version, get("/")).await? else {
        return Err(Unexpected("the version did not reload after the breach").into());
    };
    assert_eq!(body(&response), "fine");
    Ok(())
}

#[tokio::test]
async fn test_allocating_without_bound_exceeds_the_memory_limit() -> Result {
    let pool = pool()?;
    let limits = Limits {
        memory_mib: 32,
        ..Limits::default()
    };
    let version = version(
        vec![esm(
            "index.js",
            r#"export default { fetch() {
                const kept = [];
                for (let i = 0; ; i++) { kept.push({ i, text: "x".repeat(64) + i }); }
            } };"#,
        )],
        limits,
    )?;
    assert!(matches!(
        invoke(&pool, &version, get("/")).await?,
        Answer::Exceeded(Breach::Memory)
    ));
    Ok(())
}

#[tokio::test]
async fn test_wait_until_work_runs_after_the_response() -> Result {
    let pool = pool()?;
    let response = respond(
        &pool,
        r"let finished = 0;
        export default {
            fetch(request, env, ctx) {
                ctx.waitUntil(new Promise((resolve) => setTimeout(() => { finished++; resolve(); }, 10)));
                return new Response(String(finished));
            },
        };",
        "/",
    )
    .await?;
    assert_eq!(body(&response), "0");
    Ok(())
}

#[tokio::test]
async fn test_a_scheduled_handler_completes() -> Result {
    let pool = pool()?;
    let version = version(
        vec![esm(
            "index.js",
            r#"export default { async scheduled(event) {
                if (event.cron !== "* * * * *" || event.scheduledTime !== 60000) throw new Error("wrong event");
            } };"#,
        )],
        Limits::default(),
    )?;
    let event = Event::Scheduled {
        cron: "* * * * *".to_owned(),
        slot: UnixMillis::from_ms(60_000),
    };
    assert!(matches!(
        invoke(&pool, &version, event).await?,
        Answer::Completed
    ));
    Ok(())
}

// A server that answers one request with the request line it read.
async fn echo() -> Result<String> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let address = listener.local_addr()?;
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await?;
        let mut buffer = vec![0; 4096];
        let read = stream.read(&mut buffer).await?;
        let request = String::from_utf8_lossy(&buffer[..read]).into_owned();
        let line = request.lines().next().unwrap_or_default().to_owned();
        let reply = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{line}",
            line.len()
        );
        stream.write_all(reply.as_bytes()).await
    });
    Ok(format!("http://{address}"))
}

#[tokio::test]
async fn test_fetch_reaches_a_server() -> Result {
    let pool = pool()?;
    let target = echo().await?;
    let source = format!(
        r#"export default {{
            async fetch() {{
                const response = await fetch("{target}/upstream?x=1", {{ method: "POST", body: "data" }});
                return new Response(`${{response.status}} ${{await response.text()}}`);
            }},
        }};"#
    );
    let response = respond(&pool, &source, "/").await?;
    assert_eq!(body(&response), "200 POST /upstream?x=1 HTTP/1.1");
    Ok(())
}

#[tokio::test]
async fn test_fetch_stops_at_the_subrequest_limit() -> Result {
    let pool = pool()?;
    let limits = Limits {
        subrequests: 0,
        ..Limits::default()
    };
    let version = version(
        vec![esm(
            "index.js",
            r#"export default { async fetch() {
                try { await fetch("http://127.0.0.1:9/"); return new Response("sent"); }
                catch (error) { return new Response(error.message); }
            } };"#,
        )],
        limits,
    )?;
    let Answer::Response(response) = invoke(&pool, &version, get("/")).await? else {
        return Err(Unexpected("no response").into());
    };
    assert_eq!(
        body(&response),
        "the script made more subrequests than its limit"
    );
    Ok(())
}

#[tokio::test]
async fn test_one_executor_runs_and_drops_isolates_in_any_order() -> Result {
    let pool = start(1, Heap::new(HEAP_MIB))?;
    let limits = Limits {
        cpu_ms: 50,
        ..Limits::default()
    };
    let source = |answer: &str| {
        format!(
            r#"export default {{ fetch(request) {{
                if (new URL(request.url).pathname === "/spin") {{ for (;;) {{}} }}
                return new Response("{answer}");
            }} }};"#
        )
    };
    let first = version(vec![esm("index.js", &source("first"))], limits)?;
    let second = version(vec![esm("index.js", &source("second"))], limits)?;
    let third = version(vec![esm("index.js", &source("third"))], limits)?;
    for version in [&first, &second, &third] {
        assert!(matches!(
            invoke(&pool, version, get("/")).await?,
            Answer::Response(_)
        ));
    }
    assert!(matches!(
        invoke(&pool, &first, get("/spin")).await?,
        Answer::Exceeded(Breach::Cpu)
    ));
    for (version, answer) in [(&second, "second"), (&first, "first"), (&third, "third")] {
        let Answer::Response(response) = invoke(&pool, version, get("/")).await? else {
            return Err(Unexpected("no response").into());
        };
        assert_eq!(body(&response), answer);
    }
    Ok(())
}

#[tokio::test]
async fn test_an_invocation_under_lowered_limits_stops_at_them() -> Result {
    let pool = pool()?;
    let source = r#"export default { fetch(request) {
        if (new URL(request.url).pathname === "/spin") { for (;;) {} }
        return new Response("fine");
    } };"#;
    let generous = version(vec![esm("index.js", source)], Limits::default())?;
    assert!(matches!(
        invoke(&pool, &generous, get("/")).await?,
        Answer::Response(_)
    ));
    // The same version, as the catalog hands it out after a ceiling fell,
    // runs in the isolate made under the old limits.
    let mut lowered = LoadedVersion::clone(&generous);
    lowered.limits.cpu_ms = 50;
    let lowered = Arc::new(lowered);
    assert!(matches!(
        invoke(&pool, &lowered, get("/spin")).await?,
        Answer::Exceeded(Breach::Cpu)
    ));
    Ok(())
}

#[tokio::test]
async fn test_the_shared_heap_evicts_idle_isolates_and_refuses_a_version_too_large() -> Result {
    let pool = start(1, Heap::new(100))?;
    let limits = Limits {
        memory_mib: 64,
        ..Limits::default()
    };
    let source = |answer: &str| {
        format!(r#"export default {{ fetch() {{ return new Response("{answer}"); }} }};"#)
    };
    let first = version(vec![esm("index.js", &source("first"))], limits)?;
    let second = version(vec![esm("index.js", &source("second"))], limits)?;
    for (version, answer) in [(&first, "first"), (&second, "second"), (&first, "first")] {
        let response = response(invoke(&pool, version, get("/")).await?)?;
        assert_eq!(body(&response), answer);
    }

    let large = Limits {
        memory_mib: 128,
        ..Limits::default()
    };
    let large = version(vec![esm("index.js", &source("large"))], large)?;
    let Answer::Unloadable(error) = invoke(&pool, &large, get("/")).await? else {
        return Err(Unexpected("a version larger than the heap loaded").into());
    };
    assert!(matches!(
        error,
        LoadError::Heap {
            memory_mib: 128,
            budget_mib: 100
        }
    ));
    assert!(error.to_string().contains("100 MiB of isolate heap"));
    Ok(())
}

// The cases of open-compute's `test/conformance/fixtures/workers/portable-runtime`
// (Apache-2.0) that fall inside this runtime's API set: request and response
// round trips, headers, URLs, text codecs, digests, base64, events, aborts,
// and the runtime globals. Streams, HTMLRewriter, Buffer, WebSocketPair,
// URLPattern, MessageChannel, and Wasm are outside it.
#[tokio::test]
async fn test_the_portable_runtime_cases_of_open_compute_pass() -> Result {
    let pool = pool()?;
    let version = version(
        vec![esm(
            "index.js",
            r#"
            const hex = (buffer) =>
                [...new Uint8Array(buffer)].map((byte) => byte.toString(16).padStart(2, "0")).join("");

            async function runtime(request) {
                const url = new URL(request.url);
                const headers = new Headers(request.headers);
                headers.append("x-roundtrip", "one");
                headers.set("x-roundtrip", "two");
                const cloned = request.clone();
                const body = await cloned.text();
                const encoded = new TextEncoder().encode("portable");
                const decoded = new TextDecoder().decode(encoded);
                const digest = hex(await crypto.subtle.digest("SHA-256", encoded));
                const response = Response.json({ ok: true }, { headers: { "x-response": "portable" } });
                const responseClone = response.clone();
                const responseBody = await response.json();
                const before = performance.now();
                await new Promise((resolve) => setTimeout(resolve, 1));
                const after = performance.now();
                const target = new EventTarget();
                let custom = "";
                target.addEventListener("portable", (event) => {
                    if (event instanceof CustomEvent) custom = String(event.detail);
                }, { once: true });
                target.dispatchEvent(new CustomEvent("portable", { detail: "portable" }));
                const controller = new AbortController();
                controller.abort(new DOMException("portable", "AbortError"));
                return Response.json({
                    fetch: {
                        request: request.method === "POST" && request instanceof Request,
                        headers: headers.get("x-portable") === "yes" && headers.get("x-roundtrip") === "two",
                        body,
                        url: url.searchParams.get("a") === "1" && new URLSearchParams(url.search).size === 2,
                        response: responseClone instanceof Response
                            && responseClone.headers.get("x-response") === "portable"
                            && responseBody.ok === true,
                    },
                    binary: {
                        text: decoded,
                        digest,
                        base64: btoa(String.fromCharCode(...encoded)),
                    },
                    events: { custom, aborted: controller.signal.aborted },
                    runtime: {
                        uuid: /^[0-9a-f-]{36}$/.test(crypto.randomUUID()),
                        performance: Number.isFinite(before) && after >= before,
                        navigator: typeof navigator.userAgent === "string" && navigator.userAgent.length > 0,
                    },
                });
            }

            export default {
                async fetch(request) {
                    const path = new URL(request.url).pathname;
                    if (path === "/runtime" && request.method === "POST") return runtime(request);
                    return new Response("not found", { status: 404 });
                },
            };
            "#,
        )],
        Limits::default(),
    )?;
    let event = Event::Fetch(HttpRequest {
        method: "POST".to_owned(),
        url: "http://scripts.example/runtime?b=2&a=1".to_owned(),
        headers: vec![("x-portable".to_owned(), "yes".to_owned())],
        body: b"portable-body".to_vec().into(),
    });
    let response = response(invoke(&pool, &version, event).await?)?;
    let actual: serde_json::Value = serde_json::from_str(&body(&response))?;
    let expected = serde_json::json!({
        "fetch": {
            "request": true,
            "headers": true,
            "body": "portable-body",
            "url": true,
            "response": true,
        },
        "binary": {
            "text": "portable",
            "digest": "01e782826ae5182220bd6158f883d01ceb1bce659dc020e7c511f802a9aa7737",
            "base64": "cG9ydGFibGU=",
        },
        "events": { "custom": "portable", "aborted": true },
        "runtime": { "uuid": true, "performance": true, "navigator": true },
    });
    assert_eq!(actual, expected);
    Ok(())
}

#[tokio::test]
async fn test_env_binds_each_bucket_with_the_r2_methods() -> Result {
    let pool = pool()?;
    let mut loaded = version(
        vec![esm(
            "index.js",
            r#"export default { fetch(request, env) {
                const methods = ["head", "get", "put", "delete", "list"];
                return Response.json({
                    files: methods.every((name) => typeof env.FILES[name] === "function"),
                    other: env.OTHER === undefined,
                });
            } };"#,
        )],
        Limits::default(),
    )?;
    Arc::make_mut(&mut loaded)
        .buckets
        .insert("FILES".to_owned(), "files".parse()?);
    let response = response(invoke(&pool, &loaded, get("/")).await?)?;
    let actual: serde_json::Value = serde_json::from_str(&body(&response))?;
    assert_eq!(actual, serde_json::json!({ "files": true, "other": true }));
    Ok(())
}

#[tokio::test]
async fn test_env_binds_each_kms_key_and_authority_with_its_operations() -> Result {
    let pool = pool()?;
    let mut loaded = version(
        vec![esm(
            "index.js",
            r#"export default { fetch(request, env) {
                const methods = [
                    "encrypt", "decrypt", "rewrap", "dataKey", "sign", "verify", "publicKey",
                ];
                return Response.json({
                    orders: methods.every((name) => typeof env.ORDERS[name] === "function"),
                    internal: ["issue", "bundle"].every(
                        (name) => typeof env.INTERNAL[name] === "function",
                    ),
                    other: env.OTHER === undefined,
                });
            } };"#,
        )],
        Limits::default(),
    )?;
    let version = Arc::make_mut(&mut loaded);
    version.kms.insert("ORDERS".to_owned(), "orders".parse()?);
    version
        .ca
        .insert("INTERNAL".to_owned(), "internal".parse()?);
    let response = response(invoke(&pool, &loaded, get("/")).await?)?;
    let actual: serde_json::Value = serde_json::from_str(&body(&response))?;
    assert_eq!(
        actual,
        serde_json::json!({ "orders": true, "internal": true, "other": true })
    );
    Ok(())
}

#[tokio::test]
async fn test_env_binds_each_ledger_and_its_calls_may_reach_the_guest_api() -> Result {
    let pool = pool()?;
    let mut loaded = version(
        vec![esm(
            "index.js",
            r#"export default { async fetch(request, env) {
                const methods = [
                    "append", "read", "follow", "tail", "claim", "release", "trim",
                    "putSnapshot", "putSnapshotObjects", "snapshot", "snapshots",
                ];
                let refused = "";
                try {
                    await env.JOURNAL.tail();
                } catch (error) {
                    refused = error.message;
                }
                return Response.json({
                    journal: methods.every((name) => typeof env.JOURNAL[name] === "function"),
                    path: !refused.includes("is not a path a script may call"),
                });
            } };"#,
        )],
        Limits::default(),
    )?;
    let version = Arc::make_mut(&mut loaded);
    version
        .ledgers
        .insert("JOURNAL".to_owned(), "journal".parse()?);
    let response = response(invoke(&pool, &loaded, get("/")).await?)?;
    let actual: serde_json::Value = serde_json::from_str(&body(&response))?;
    assert_eq!(actual, serde_json::json!({ "journal": true, "path": true }));
    Ok(())
}

#[tokio::test]
async fn test_env_binds_the_project_api_sandboxes_and_functions() -> Result {
    let pool = pool()?;
    let mut loaded = version(
        vec![esm(
            "index.js",
            r#"export default { async fetch(request, env) {
                const has = (binding, names) =>
                    names.every((name) => typeof binding?.[name] === "function");
                let outside = "";
                try {
                    await env.CAPSID.fetch("/projects");
                } catch (error) {
                    outside = error.message;
                }
                return Response.json({
                    api: has(env.CAPSID, ["fetch"]),
                    sandboxes: has(env.SANDBOXES, [
                        "create", "get", "list", "remove", "logs", "exec", "command",
                    ]),
                    embed: has(env.EMBED, ["call", "spawn", "result", "done"]),
                    outside,
                });
            } };"#,
        )],
        Limits::default(),
    )?;
    let version = Arc::make_mut(&mut loaded);
    version.sandboxes = true;
    version
        .functions
        .insert("EMBED".to_owned(), "embed".parse()?);
    let response = response(invoke(&pool, &loaded, get("/")).await?)?;
    let actual: serde_json::Value = serde_json::from_str(&body(&response))?;
    assert_eq!(
        actual,
        serde_json::json!({
            "api": true,
            "sandboxes": true,
            "embed": true,
            "outside": "CAPSID.fetch takes a path under /v1/, not /projects",
        })
    );
    Ok(())
}

#[tokio::test]
async fn test_an_event_runs_the_event_handler_and_fails_without_one() -> Result {
    let pool = pool()?;
    let handled = version(
        vec![esm(
            "index.js",
            r#"export default { event(event) {
                if (event.kind !== "instance" || event.state !== "running")
                    throw new Error(`unexpected ${JSON.stringify(event)}`);
            } };"#,
        )],
        Limits::default(),
    )?;
    let event: event::Event = serde_json::from_value(serde_json::json!({
        "sequence": 7,
        "at": 1,
        "project": ProjectId::DEFAULT,
        "kind": "instance",
        "object": "web",
        "change": "updated",
        "state": "running",
    }))?;
    let answer = invoke(&pool, &handled, Event::Delivered(Box::new(event.clone()))).await?;
    assert!(matches!(answer, Answer::Completed));
    let unhandled = version(
        vec![esm("index.js", "export default {};")],
        Limits::default(),
    )?;
    let answer = invoke(&pool, &unhandled, Event::Delivered(Box::new(event))).await?;
    assert!(matches!(answer, Answer::Failed));
    Ok(())
}

#[tokio::test]
async fn test_reconcile_answers_with_the_status_finalizers_and_wait_it_asked_for() -> Result {
    let pool = pool()?;
    let reconciler = version(
        vec![esm(
            "index.js",
            r#"export default { reconcile(object, env, ctx) {
                if (object.removing_since !== null) {
                    ctx.release("counter");
                    return;
                }
                ctx.status({ observed_generation: object.generation, count: object.spec.count });
                ctx.finalize("counter");
                return { after_ms: 5000 };
            } };"#,
        )],
        Limits::default(),
    )?;
    let object: CustomObject = serde_json::from_value(serde_json::json!({
        "id": CustomObjectId::new(),
        "kind": KindId::new(),
        "kind_name": "counter",
        "project": ProjectId::DEFAULT,
        "name": "one",
        "spec": { "count": 3 },
        "generation": 2,
        "revision": 4,
        "created_at": 1,
        "updated_at": 1,
    }))?;
    let answer = invoke(
        &pool,
        &reconciler,
        Event::Reconcile(Box::new(object.clone())),
    )
    .await?;
    let asked: serde_json::Value = serde_json::from_str(&body(&response(answer)?))?;
    assert_eq!(
        asked,
        serde_json::json!({
            "status": { "observed_generation": 2, "count": 3 },
            "finalize": ["counter"],
            "release": [],
            "after_ms": 5000,
        })
    );

    let removing = CustomObject {
        removing_since: Some(UnixMillis::from_ms(2)),
        ..object.clone()
    };
    let answer = invoke(&pool, &reconciler, Event::Reconcile(Box::new(removing))).await?;
    let asked: serde_json::Value = serde_json::from_str(&body(&response(answer)?))?;
    assert_eq!(
        asked,
        serde_json::json!({ "finalize": [], "release": ["counter"] })
    );

    let unhandled = version(
        vec![esm("index.js", "export default {};")],
        Limits::default(),
    )?;
    let answer = invoke(&pool, &unhandled, Event::Reconcile(Box::new(object))).await?;
    assert!(matches!(answer, Answer::Failed));
    Ok(())
}
