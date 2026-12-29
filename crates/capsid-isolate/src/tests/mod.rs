mod bodies;
pub(crate) mod durables;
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
use capsid_model::script::{Limits, LoadedVersion, Module, ModuleKind};
use capsid_protocol::{ContentDigest, guest::LOOPBACK};
use tokio::{sync::mpsc, time};

use crate::{
    body::Body,
    executor::{Breach, Durables, Heap, Pool},
    guest::Api,
    invocation::{Answer, Event, HttpRequest, HttpResponse},
    tests::durables::Memory,
};

pub(crate) const ANSWER_TIMEOUT: Duration = Duration::from_secs(30);

const HEAP_MIB: u64 = 4096;

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct Unexpected(&'static str);

pub(crate) fn esm(name: &str, source: &str) -> Module {
    Module {
        name: name.to_owned(),
        kind: ModuleKind::of(name).unwrap_or(ModuleKind::Text),
        source: source.to_owned(),
    }
}

pub(crate) fn version(modules: Vec<Module>, limits: Limits) -> Result<Arc<LoadedVersion>> {
    let mut digest = String::new();
    for module in &modules {
        digest.push_str(&module.name);
        digest.push_str(&module.source);
    }
    let mut env = BTreeMap::new();
    env.insert("GREETING".to_owned(), "hello".to_owned());
    let id = ContentDigest::of(digest.as_bytes());
    Ok(Arc::new(LoadedVersion {
        build: id.clone(),
        id,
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
    let answer = pool.invoke(Arc::clone(version), event);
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
async fn test_env_project_api_takes_only_v1_paths() -> Result {
    let pool = pool()?;
    let loaded = version(
        vec![esm(
            "index.js",
            r#"export default { async fetch(request, env) {
                let outside = "";
                try {
                    await env.CAPSID.fetch("/projects");
                } catch (error) {
                    outside = error.message;
                }
                return Response.json({ outside });
            } };"#,
        )],
        Limits::default(),
    )?;
    let response = response(invoke(&pool, &loaded, get("/")).await?)?;
    let actual: serde_json::Value = serde_json::from_str(&body(&response))?;
    assert_eq!(
        actual,
        serde_json::json!({
            "outside": "CAPSID.fetch takes a path under /v1/, not /projects",
        })
    );
    Ok(())
}
