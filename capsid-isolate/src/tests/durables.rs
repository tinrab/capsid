use std::{
    collections::HashMap,
    fs,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use capsid_core::{sync::lock, testing::Result};
use capsid_model::{
    durable::{METHOD_HEADER, shard_of},
    script::{DurableBinding, HostClass, HostScript, HostView, Limits, LoadedVersion, OwnedShard},
};
use capsid_protocol::{
    DurableClassId,
    durable::{Commit, ObjectQuery},
};
use hyper::StatusCode;
use tokio::{
    runtime::Handle,
    sync::{mpsc, watch},
    time,
};

use crate::{
    catalog::Catalog,
    conversion::to_usize,
    error::Error,
    executor::{Durables, Heap, Pool},
    guest::Guest,
    invocation::{Answer, HttpRequest, HttpResponse},
    storage::{CommitError, Committer, Pending, Stored},
    tests::{ANSWER_TIMEOUT, HEAP_MIB, Unexpected, body, esm, response, version},
};

const SHARDS: u16 = 4;

// The shard this host does not own.
const FOREIGN_SHARD: u16 = 3;

const IDLE: Duration = Duration::from_millis(200);

// Long enough for a sweep to find an object past `IDLE`.
const EVICTED: Duration = Duration::from_millis(700);

// A worker's copy of each object: its database file and last sequence.
#[derive(Default)]
struct Copies {
    files: Mutex<HashMap<String, (Vec<u8>, u64)>>,

    commits: AtomicUsize,

    loads: AtomicUsize,

    refuse: AtomicBool,

    // False while acknowledgements are held back.
    flowing: Option<watch::Sender<bool>>,
}

// A committer that keeps objects in memory and applies each commit's pages
// to a copy of the file, as a replica does.
#[derive(Clone)]
pub(crate) struct Memory {
    copies: Arc<Copies>,
}

impl Default for Memory {
    fn default() -> Self {
        let (flowing, _) = watch::channel(true);
        Self {
            copies: Arc::new(Copies {
                flowing: Some(flowing),
                ..Copies::default()
            }),
        }
    }
}

impl Memory {
    fn hold(&self, held: bool) {
        if let Some(flowing) = &self.copies.flowing {
            flowing.send_replace(!held);
        }
    }

    fn refuse(&self, refused: bool) {
        self.copies.refuse.store(refused, Ordering::SeqCst);
    }

    fn commits(&self) -> usize {
        self.copies.commits.load(Ordering::SeqCst)
    }

    fn loads(&self) -> usize {
        self.copies.loads.load(Ordering::SeqCst)
    }
}

fn apply(file: &mut Vec<u8>, commit: &Commit) -> Result<(), Error> {
    let page = to_usize(commit.page_size, "page size")?;
    for written in &commit.pages {
        let at = to_usize(written.number - 1, "page number")? * page;
        if file.len() < at + page {
            file.resize(at + page, 0);
        }
        file[at..at + page].copy_from_slice(&written.data);
    }
    file.resize(to_usize(commit.size_pages, "database size")? * page, 0);
    Ok(())
}

impl Committer for Memory {
    fn commit(&self, commit: Commit) -> Pending<Result<u64, CommitError>> {
        let copies = Arc::clone(&self.copies);
        Box::pin(async move {
            if let Some(flowing) = &copies.flowing {
                let mut flowing = flowing.subscribe();
                let _ = flowing.wait_for(|flowing| *flowing).await;
            }

            if copies.refuse.load(Ordering::SeqCst) {
                return Err(CommitError::Refused(
                    "the shard has a newer generation".to_owned(),
                ));
            }

            // Through the wire format, as the guest API carries it.
            let encoded = commit
                .encode()
                .map_err(|error| CommitError::Failed(error.into()))?;
            let commit =
                Commit::decode(&encoded).map_err(|error| CommitError::Failed(error.into()))?;
            let mut files = lock(&copies.files);
            let (file, sequence) = files.entry(commit.key.clone()).or_default();
            if commit.sequence != *sequence + 1 {
                return Err(CommitError::Refused(format!(
                    "commit {} follows {}",
                    commit.sequence, sequence
                )));
            }

            apply(file, &commit).map_err(CommitError::Failed)?;
            *sequence = commit.sequence;
            copies.commits.fetch_add(1, Ordering::SeqCst);
            Ok(commit.sequence)
        })
    }

    fn load(
        &self,
        _class: DurableClassId,
        key: &str,
        _query: ObjectQuery,
    ) -> Pending<Result<Option<Stored>, CommitError>> {
        let copies = Arc::clone(&self.copies);
        let key = key.to_owned();
        Box::pin(async move {
            copies.loads.fetch_add(1, Ordering::SeqCst);
            Ok(lock(&copies.files)
                .get(&key)
                .map(|(data, sequence)| Stored {
                    data: data.clone(),
                    sequence: *sequence,
                }))
        })
    }
}

// A script host with one executor that serves class `rooms`, backed by the
// `Room` class of `source`, and owns every shard but one.
struct Host {
    catalog: Arc<Catalog>,

    memory: Memory,

    data: tempfile::TempDir,

    id: DurableClassId,
}

fn host(source: &str) -> Result<Host> {
    crate::install_tls();
    let data = tempfile::tempdir()?;
    let memory = Memory::default();
    let (calls, receiver) = mpsc::unbounded_channel();
    let pool = Pool::start(
        1,
        Heap::new(HEAP_MIB),
        Durables {
            root: data.path().to_owned(),
            committer: Arc::new(memory.clone()),
            calls,
        },
    )?;
    let catalog = Arc::new(Catalog::create(
        pool,
        Arc::new(Guest::create(Handle::current())?),
    ));
    tokio::spawn(Arc::clone(&catalog).calls(receiver));

    let host = Host {
        catalog,
        memory,
        data,
        id: DurableClassId::new(),
    };
    host.deploy(source)?;
    Ok(host)
}

// A key that starts with `prefix` and whose shard this host owns, or
// doesn't.
fn key(prefix: &str, owned: bool) -> Result<String> {
    (0..1000)
        .map(|index| format!("{prefix}-{index}"))
        .find(|key| (shard_of(key, SHARDS) == FOREIGN_SHARD) != owned)
        .ok_or_else(|| Unexpected("no key on that shard").into())
}

fn get(path: &str) -> HttpRequest {
    HttpRequest {
        method: "GET".to_owned(),
        url: format!("http://rooms.example{path}"),
        headers: Vec::new(),
        body: Vec::new(),
    }
}

// A call of the object's method `method` with JSON `args`.
fn method(method: &str, args: &serde_json::Value) -> HttpRequest {
    HttpRequest {
        method: "POST".to_owned(),
        url: "http://rooms.example/".to_owned(),
        headers: vec![(METHOD_HEADER.to_owned(), method.to_owned())],
        body: args.to_string().into_bytes(),
    }
}

impl Host {
    // Makes `source` the active version of the script behind `rooms`.
    fn deploy(&self, source: &str) -> Result {
        // A CPU limit a busy loop reaches quickly.
        let limits = Limits {
            cpu_ms: 500,
            ..Limits::default()
        };
        let base = version(vec![esm("index.js", source)], limits)?;
        let mut loaded = LoadedVersion::clone(&base);
        loaded.durables.insert(
            "ROOMS".to_owned(),
            DurableBinding {
                class: "rooms".parse()?,
                id: self.id,
                shards: SHARDS,
            },
        );
        let loaded = Arc::new(loaded);
        let script: HostScript =
            serde_json::from_value(serde_json::json!({"name": "test", "active": loaded.id}))?;
        self.catalog.update(HostView {
            scripts: vec![script],
            durables: vec![HostClass {
                id: self.id,
                name: "rooms".parse()?,
                script: "test".parse()?,
                export: "Room".to_owned(),
                shards: SHARDS,
                storage_mib: 16,
                idle_ms: u64::try_from(IDLE.as_millis())?,
                owned: (0..SHARDS)
                    .filter(|index| *index != FOREIGN_SHARD)
                    .map(|index| OwnedShard {
                        index,
                        generation: 1,
                    })
                    .collect(),
            }],
            refused: None,
        });
        self.catalog.preload(loaded);
        Ok(())
    }

    async fn send(&self, key: &str, request: HttpRequest) -> Result<Answer> {
        let answer =
            time::timeout(ANSWER_TIMEOUT, self.catalog.durable(self.id, key, request)).await?;
        answer.map_err(|(status, message)| format!("{status}: {message}").into())
    }

    async fn fetch(&self, key: &str, path: &str) -> Result<HttpResponse> {
        response(self.send(key, get(path)).await?)
    }

    async fn text(&self, key: &str, path: &str) -> Result<String> {
        Ok(body(&self.fetch(key, path).await?))
    }
}

const COUNTER: &str = r#"
    let constructed = 0;
    export class Room {
        constructor(ctx, env) {
            this.ctx = ctx;
            this.env = env;
            constructed++;
            ctx.storage.sql("CREATE TABLE IF NOT EXISTS visits (path TEXT)");
        }

        async fetch(request) {
            const path = new URL(request.url).pathname;
            const storage = this.ctx.storage;
            if (path === "/two") {
                storage.put("a", 1);
                storage.put("b", 2);
                return new Response("two");
            }
            if (path === "/hidden") {
                const refused = [];
                for (const query of [
                    "SELECT * FROM _capsid_kv",
                    "SELECT * FROM _CAPSID_META",
                    "CREATE TABLE _capsid_mine (x)",
                    "PRAGMA journal_mode = delete",
                    "ATTACH 'other.db' AS other",
                    "COMMIT",
                ]) {
                    try { storage.sql(query); refused.push(false); }
                    catch (error) { refused.push(/not authorized|prohibited/.test(error.message)); }
                }
                return new Response(refused.join(","));
            }
            if (path === "/spin") {
                storage.put("count", 1000);
                for (;;) {}
            }
            storage.sql("INSERT INTO visits VALUES (?)", path);
            const count = (storage.get("count") ?? 0) + 1;
            storage.put("count", count);
            const [{ visits }] = storage.sql("SELECT count(*) AS visits FROM visits");
            return new Response(`${count} ${visits} ${constructed}`);
        }

        add(amount) {
            const count = (this.ctx.storage.get("count") ?? 0) + amount;
            this.ctx.storage.put("count", count);
            return { count, key: this.ctx.key };
        }

        async relay(other, amount) {
            return await this.env.ROOMS.get(other).add(amount);
        }
    }

    export default { fetch() { return new Response("script"); } };
"#;

#[tokio::test]
async fn test_an_object_keeps_its_count_across_requests_and_evictions() -> Result {
    let host = host(COUNTER)?;
    let room = key("room", true)?;
    assert_eq!(host.text(&room, "/").await?, "1 1 1");
    assert_eq!(host.text(&room, "/").await?, "2 2 1");

    // Evicted, it opens again from its local file with a new instance.
    time::sleep(EVICTED).await;
    assert_eq!(host.text(&room, "/").await?, "3 3 2");
    assert_eq!(host.memory.loads(), 1);

    // Without a local file, it opens from the worker's copy.
    time::sleep(EVICTED).await;
    fs::remove_dir_all(host.data.path().join("durables"))?;
    assert_eq!(host.text(&room, "/").await?, "4 4 3");
    assert_eq!(host.memory.loads(), 2);
    Ok(())
}

#[tokio::test]
async fn test_the_writes_of_one_turn_make_one_commit() -> Result {
    let host = host(COUNTER)?;
    let room = key("room", true)?;
    host.text(&room, "/").await?;
    let before = host.memory.commits();
    assert_eq!(host.text(&room, "/two").await?, "two");
    assert_eq!(host.memory.commits(), before + 1);
    Ok(())
}

#[tokio::test]
async fn test_a_response_waits_until_its_commit_is_acknowledged() -> Result {
    let host = Arc::new(host(COUNTER)?);
    let room = key("room", true)?;
    host.text(&room, "/").await?;

    host.memory.hold(true);
    let sent = {
        let host = Arc::clone(&host);
        let room = room.clone();
        tokio::spawn(async move { host.text(&room, "/").await.ok() })
    };
    time::sleep(Duration::from_millis(300)).await;
    assert!(
        !sent.is_finished(),
        "the response left before its commit was durable"
    );
    host.memory.hold(false);
    assert_eq!(sent.await?.as_deref(), Some("2 2 1"));
    Ok(())
}

#[tokio::test]
async fn test_a_refused_commit_resets_the_object_to_its_last_acknowledged_state() -> Result {
    let host = host(COUNTER)?;
    let room = key("room", true)?;
    assert_eq!(host.text(&room, "/").await?, "1 1 1");

    host.memory.refuse(true);
    let Answer::Reset(reason) = host.send(&room, get("/")).await? else {
        return Err(Unexpected("a refused commit was answered").into());
    };
    assert!(reason.contains("refused"), "{reason}");
    host.memory.refuse(false);

    // A new instance reads the worker's copy, which never had the refused
    // write.
    assert_eq!(host.text(&room, "/").await?, "2 2 2");
    assert_eq!(host.memory.loads(), 2);
    Ok(())
}

#[tokio::test]
async fn test_a_breach_drops_the_isolate_and_rolls_back_the_turn() -> Result {
    let host = host(COUNTER)?;
    let room = key("room", true)?;
    assert_eq!(host.text(&room, "/").await?, "1 1 1");
    let Answer::Exceeded(_) = host.send(&room, get("/spin")).await? else {
        return Err(Unexpected("the busy loop did not break a limit").into());
    };
    assert_eq!(host.text(&room, "/").await?, "2 2 1");
    Ok(())
}

#[tokio::test]
async fn test_the_runtime_tables_and_unsafe_statements_are_hidden_from_sql() -> Result {
    let host = host(COUNTER)?;
    let room = key("room", true)?;
    assert_eq!(
        host.text(&room, "/hidden").await?,
        "true,true,true,true,true,true"
    );
    Ok(())
}

#[tokio::test]
async fn test_exclusive_holds_other_requests_until_it_settles() -> Result {
    let host = Arc::new(host(
        r#"
        export class Room {
            constructor(ctx) { this.ctx = ctx; }
            async fetch(request) {
                if (new URL(request.url).pathname === "/slow") {
                    await this.ctx.exclusive(async () => {
                        await new Promise((resolve) => setTimeout(resolve, 300));
                        this.value = "set";
                    });
                    return new Response("slow");
                }
                return new Response(this.value ?? "unset");
            }
        }
        "#,
    )?);
    let room = key("room", true)?;
    let slow = {
        let host = Arc::clone(&host);
        let room = room.clone();
        tokio::spawn(async move { host.text(&room, "/slow").await.ok() })
    };
    time::sleep(Duration::from_millis(100)).await;
    assert_eq!(host.text(&room, "/fast").await?, "set");
    assert_eq!(slow.await?.as_deref(), Some("slow"));
    Ok(())
}

#[tokio::test]
async fn test_objects_call_each_others_methods_through_env() -> Result {
    let host = host(COUNTER)?;
    let first = key("first", true)?;
    let second = key("second", true)?;
    let relayed = response(
        host.send(&first, method("relay", &serde_json::json!([second, 5])))
            .await?,
    )?;
    assert_eq!(relayed.status, 200);
    let value: serde_json::Value = serde_json::from_slice(&relayed.body)?;
    assert_eq!(value, serde_json::json!({"count": 5, "key": second}));

    let added = response(
        host.send(&second, method("add", &serde_json::json!([1])))
            .await?,
    )?;
    let value: serde_json::Value = serde_json::from_slice(&added.body)?;
    assert_eq!(value["count"], 6);

    let missing = response(
        host.send(&first, method("toString", &serde_json::json!([])))
            .await?,
    )?;
    assert_eq!(missing.status, 500);
    Ok(())
}

#[tokio::test]
async fn test_a_key_on_a_shard_this_host_does_not_own_is_misdirected() -> Result {
    let host = host(COUNTER)?;
    let foreign = key("far", false)?;
    let Err((status, message)) = host.catalog.durable(host.id, &foreign, get("/")).await else {
        return Err(Unexpected("a foreign key was served").into());
    };
    assert_eq!(status, StatusCode::MISDIRECTED_REQUEST);
    assert!(message.contains("another host"), "{message}");
    let Err((status, _)) = host
        .catalog
        .durable(DurableClassId::new(), "x", get("/"))
        .await
    else {
        return Err(Unexpected("an unknown class was served").into());
    };
    assert_eq!(status, StatusCode::MISDIRECTED_REQUEST);

    // An object's call to one there goes to the worker, which isn't here.
    let near = key("near", true)?;
    let relayed = response(
        host.send(&near, method("relay", &serde_json::json!([foreign, 1])))
            .await?,
    )?;
    assert_eq!(relayed.status, 500);
    assert!(body(&relayed).contains("worker"), "{}", body(&relayed));
    Ok(())
}

#[tokio::test]
async fn test_a_new_version_takes_an_object_over_with_its_storage() -> Result {
    let host = host(COUNTER)?;
    let room = key("room", true)?;
    assert_eq!(host.text(&room, "/").await?, "1 1 1");
    host.deploy(&COUNTER.replace("${count} ${visits}", "new ${count} ${visits}"))?;
    assert_eq!(host.text(&room, "/").await?, "new 2 2 1");
    Ok(())
}
