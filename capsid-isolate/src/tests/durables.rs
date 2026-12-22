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
    durable::{self, METHOD_HEADER, shard_of},
    script::{DurableBinding, HostClass, HostScript, HostView, Limits, LoadedVersion, OwnedShard},
    time::UnixMillis,
};
use capsid_protocol::{
    DurableClassId,
    durable::{Commit, ObjectQuery},
    guest::LOOPBACK,
};
use futures_util::FutureExt as _;
use http_body_util::BodyExt as _;
use hyper::StatusCode;
use tokio::{
    runtime::Handle,
    sync::{mpsc, watch},
    time,
};

use crate::{
    body::{Body, Stream},
    catalog::Catalog,
    conversion::to_usize,
    error::Error,
    executor::{Durables, Heap, Pool},
    guest::{Api, Guest},
    invocation::{AlarmRun, Answer, HttpRequest, HttpResponse, ObjectEvent},
    sockets::Sockets,
    storage::{CommitError, Committer, Pending, Stored},
    tests::{ANSWER_TIMEOUT, HEAP_MIB, Unexpected, body, esm, response, version},
};

const SHARDS: u16 = 4;

// The shard this host does not own.
const FOREIGN_SHARD: u16 = 3;

const IDLE_TIMEOUT: Duration = Duration::from_millis(200);

// Long enough for a sweep to find an object past `IDLE_TIMEOUT`.
const EVICTION_DELAY: Duration = Duration::from_millis(700);

// A worker's copy of each object: its database file, last sequence, and the
// alarm its last commit carried.
#[derive(Default)]
struct Copies {
    files: Mutex<HashMap<String, (Vec<u8>, u64)>>,

    alarms: Mutex<HashMap<String, Option<u64>>>,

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
    pub(crate) fn hold(&self, held: bool) {
        if let Some(flowing) = &self.copies.flowing {
            flowing.send_replace(!held);
        }
    }

    fn refuse(&self, refused: bool) {
        self.copies.refuse.store(refused, Ordering::SeqCst);
    }

    // The alarm of the key's last acknowledged commit.
    pub(crate) fn alarm(&self, key: &str) -> Option<u64> {
        lock(&self.copies.alarms).get(key).copied().flatten()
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
            lock(&copies.alarms).insert(commit.key.clone(), commit.alarm_at.map(UnixMillis::as_ms));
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
pub(crate) struct Host {
    pub(crate) catalog: Arc<Catalog>,

    pub(crate) memory: Memory,

    data: tempfile::TempDir,

    pub(crate) id: DurableClassId,

    // The project's ceilings on one object, which `deploy` sends.
    pub(crate) limits: durable::Limits,
}

pub(crate) fn host(source: &str) -> Result<Host> {
    host_on(source, Memory::default(), DurableClassId::new())
}

// A host that keeps its objects in `memory`, as a worker's replicas, for
// class `id`; a second host on the same memory takes over from the first.
pub(crate) fn host_on(source: &str, memory: Memory, id: DurableClassId) -> Result<Host> {
    crate::install_tls();
    let data = tempfile::tempdir()?;
    let (calls, receiver) = mpsc::unbounded_channel();
    let (alarms, notes) = mpsc::unbounded_channel();
    let sockets = Arc::new(Sockets::default());
    let api = Api::new(LOOPBACK.into());
    let pool = Pool::start(
        1,
        Heap::new(HEAP_MIB),
        Durables {
            root: data.path().to_owned(),
            committer: Arc::new(memory.clone()),
            calls,
            sockets: Arc::clone(&sockets),
            alarms: alarms.clone(),
            api: api.clone(),
        },
    )?;
    let catalog = Arc::new(Catalog::create(
        pool,
        Arc::new(Guest::create(api, Handle::current())?),
        sockets,
        alarms,
    ));
    tokio::spawn(Arc::clone(&catalog).calls(receiver));
    tokio::spawn(Arc::clone(&catalog).run_alarms(notes));

    let host = Host {
        catalog,
        memory,
        data,
        id,
        limits: durable::Limits::default(),
    };
    host.deploy(source)?;
    Ok(host)
}

// A key that starts with `prefix` and whose shard this host owns, or
// doesn't.
pub(crate) fn key(prefix: &str, owned: bool) -> Result<String> {
    (0..1000)
        .map(|index| format!("{prefix}-{index}"))
        .find(|key| (shard_of(key, SHARDS) == FOREIGN_SHARD) != owned)
        .ok_or_else(|| Unexpected("no key on that shard").into())
}

pub(crate) fn get(path: &str) -> HttpRequest {
    HttpRequest {
        method: "GET".to_owned(),
        url: format!("http://rooms.example{path}"),
        headers: Vec::new(),
        body: Body::default(),
    }
}

// A call of the object's method `method` with JSON `args`.
pub(crate) fn method(method: &str, args: &serde_json::Value) -> HttpRequest {
    HttpRequest {
        method: "POST".to_owned(),
        url: "http://rooms.example/".to_owned(),
        headers: vec![(METHOD_HEADER.to_owned(), method.to_owned())],
        body: args.to_string().into(),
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
                idle_ms: u64::try_from(IDLE_TIMEOUT.as_millis())?,
                limits: self.limits,
                owned: (0..SHARDS)
                    .filter(|index| *index != FOREIGN_SHARD)
                    .map(|index| OwnedShard {
                        index,
                        generation: 1,
                    })
                    .collect(),
            }],
            refused: None,
            refused_durables: None,
        });
        self.catalog.preload(loaded);
        Ok(())
    }

    pub(crate) async fn event(&self, key: &str, event: ObjectEvent) -> Result<Answer> {
        let answer =
            time::timeout(ANSWER_TIMEOUT, self.catalog.durable(self.id, key, event)).await?;
        answer.map_err(|(status, message)| format!("{status}: {message}").into())
    }

    pub(crate) async fn send(&self, key: &str, request: HttpRequest) -> Result<Answer> {
        self.event(key, ObjectEvent::Fetch(request)).await
    }

    pub(crate) async fn fetch(&self, key: &str, path: &str) -> Result<HttpResponse> {
        response(self.send(key, get(path)).await?)
    }

    pub(crate) async fn text(&self, key: &str, path: &str) -> Result<String> {
        Ok(body(&self.fetch(key, path).await?))
    }

    // Lets go of every shard, as when they move to another host.
    pub(crate) fn disown(&self) -> Result {
        let script: HostScript = serde_json::from_value(serde_json::json!({"name": "test"}))?;
        self.catalog.update(HostView {
            scripts: vec![script],
            durables: Vec::new(),
            refused: None,
            refused_durables: None,
        });
        Ok(())
    }

    // The JSON a method of the object answers.
    pub(crate) async fn call(
        &self,
        key: &str,
        name: &str,
        args: serde_json::Value,
    ) -> Result<serde_json::Value> {
        let answered = response(self.send(key, method(name, &args)).await?)?;
        if answered.status != 200 {
            return Err(format!("{name} answered {}: {}", answered.status, body(&answered)).into());
        }
        Ok(serde_json::from_str(&body(&answered))?)
    }
}

const COUNTER: &str = r#"
    let constructed = 0;
    let charges = 0;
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

        fail() {
            throw new Error("boom");
        }

        async blame(other) {
            try {
                await this.env.ROOMS.get(other).fail();
            } catch (error) {
                return error.message;
            }
        }

        async charge(order) {
            return await this.ctx.step(`charge-${order}`, async () => ({ charge: ++charges }));
        }

        forget(order) {
            return this.ctx.step.delete(`charge-${order}`);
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
    time::sleep(EVICTION_DELAY).await;
    assert_eq!(host.text(&room, "/").await?, "3 3 2");
    assert_eq!(host.memory.loads(), 1);

    // Without a local file, it opens from the worker's copy.
    time::sleep(EVICTION_DELAY).await;
    fs::remove_dir_all(host.data.path().join("durables"))?;
    assert_eq!(host.text(&room, "/").await?, "4 4 3");
    assert_eq!(host.memory.loads(), 2);
    Ok(())
}

#[tokio::test]
async fn test_a_caller_gets_the_message_of_a_method_that_threw() -> Result {
    let host = host(COUNTER)?;
    let message = host
        .call(
            &key("room", true)?,
            "blame",
            serde_json::json!([key("other", true)?]),
        )
        .await?;
    assert_eq!(message, "boom");
    Ok(())
}

#[tokio::test]
async fn test_a_shard_that_leaves_the_host_takes_its_local_databases() -> Result {
    let host = host(COUNTER)?;
    host.text(&key("room", true)?, "/").await?;
    let shards = host.data.path().join("durables").join(host.id.to_string());
    let databases = || -> Result<usize> {
        let mut files = 0;
        for shard in fs::read_dir(&shards)? {
            files += fs::read_dir(shard?.path())?.count();
        }
        Ok(files)
    };
    time::sleep(EVICTION_DELAY).await;
    assert_eq!(databases()?, 1);

    host.disown()?;
    time::sleep(EVICTION_DELAY).await;
    assert_eq!(databases()?, 0);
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
    let value: serde_json::Value = serde_json::from_str(&body(&relayed))?;
    assert_eq!(value, serde_json::json!({"count": 5, "key": second}));

    let added = response(
        host.send(&second, method("add", &serde_json::json!([1])))
            .await?,
    )?;
    let value: serde_json::Value = serde_json::from_str(&body(&added))?;
    assert_eq!(value["count"], 6);

    let missing = response(
        host.send(&first, method("toString", &serde_json::json!([])))
            .await?,
    )?;
    assert_eq!(missing.status, 500);
    Ok(())
}

#[tokio::test]
async fn test_a_step_runs_once_per_name_until_it_is_deleted() -> Result {
    let host = host(COUNTER)?;
    let room = key("room", true)?;
    let charge = |order: &str| serde_json::json!([order]);
    assert_eq!(
        host.call(&room, "charge", charge("a")).await?,
        serde_json::json!({"charge": 1})
    );
    assert_eq!(
        host.call(&room, "charge", charge("a")).await?,
        serde_json::json!({"charge": 1})
    );
    assert_eq!(
        host.call(&room, "charge", charge("b")).await?,
        serde_json::json!({"charge": 2})
    );

    // The result is in storage, so a new instance finds it.
    time::sleep(EVICTION_DELAY).await;
    assert_eq!(
        host.call(&room, "charge", charge("a")).await?,
        serde_json::json!({"charge": 1})
    );
    assert_eq!(
        host.call(&room, "forget", charge("a")).await?,
        serde_json::json!(true)
    );
    assert_eq!(
        host.call(&room, "charge", charge("a")).await?,
        serde_json::json!({"charge": 3})
    );
    Ok(())
}

#[tokio::test]
async fn test_a_key_on_a_shard_this_host_does_not_own_is_misdirected() -> Result {
    let host = host(COUNTER)?;
    let foreign = key("far", false)?;
    let Err((status, message)) = host
        .catalog
        .durable(host.id, &foreign, ObjectEvent::Fetch(get("/")))
        .await
    else {
        return Err(Unexpected("a foreign key was served").into());
    };
    assert_eq!(status, StatusCode::MISDIRECTED_REQUEST);
    assert!(message.contains("another host"), "{message}");
    let Err((status, _)) = host
        .catalog
        .durable(DurableClassId::new(), "x", ObjectEvent::Fetch(get("/")))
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

const ALARMS: &str = r#"
    let constructed = 0;
    export class Room {
        constructor(ctx) {
            this.ctx = ctx;
            constructed++;
        }

        async fetch(request) {
            const after = Number(new URL(request.url).searchParams.get("in") ?? "100");
            this.ctx.alarm.set(Date.now() + after);
            return new Response(String(this.ctx.alarm.get() !== null));
        }

        async alarm(info) {
            const runs = this.ctx.storage.get("runs") ?? [];
            runs.push({
                retry: info.retryCount,
                isRetry: info.isRetry,
                seen: this.ctx.alarm.get(),
                constructed,
            });
            this.ctx.storage.put("runs", runs);
            if (info.retryCount < (this.ctx.storage.get("fail") ?? 0)) throw new Error("not yet");
            const again = this.ctx.storage.get("again") ?? 0;
            if (again > 0) {
                this.ctx.storage.put("again", again - 1);
                this.ctx.alarm.set(Date.now() + 50);
            }
        }

        setup(fail, again) {
            this.ctx.storage.put("fail", fail);
            this.ctx.storage.put("again", again);
        }

        runs() {
            return this.ctx.storage.get("runs") ?? [];
        }

        at() {
            return this.ctx.alarm.get();
        }

        clear() {
            this.ctx.alarm.delete();
        }
    }
"#;

// Asks for the object's alarm runs until there are `count`.
async fn runs(
    host: &Host,
    key: &str,
    count: usize,
    within: Duration,
) -> Result<Vec<serde_json::Value>> {
    let deadline = time::Instant::now() + within;
    loop {
        let runs = host.call(key, "runs", serde_json::json!([])).await?;
        let runs = runs.as_array().cloned().unwrap_or_default();
        if runs.len() >= count {
            return Ok(runs);
        }
        if time::Instant::now() >= deadline {
            return Err(format!("{} alarm runs, not {count}: {runs:?}", runs.len()).into());
        }
        time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn test_an_alarm_runs_once_and_is_cleared_by_its_successful_turn() -> Result {
    let host = host(ALARMS)?;
    let room = key("room", true)?;
    assert_eq!(host.text(&room, "/?in=100").await?, "true");
    assert!(
        host.memory.alarm(&room).is_some(),
        "the alarm is stored with the commit"
    );

    let ran = runs(&host, &room, 1, Duration::from_secs(5)).await?;
    assert_eq!(ran[0]["retry"], 0);
    assert_eq!(ran[0]["isRetry"], false);
    // Inside its handler, the alarm that runs reads as cleared.
    assert_eq!(ran[0]["seen"], serde_json::Value::Null);

    time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        host.call(&room, "at", serde_json::json!([])).await?,
        serde_json::Value::Null
    );
    assert_eq!(host.memory.alarm(&room), None);
    assert_eq!(runs(&host, &room, 1, Duration::ZERO).await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn test_a_failed_alarm_retries_with_backoff_and_stays_stored_until_it_succeeds() -> Result {
    let host = host(ALARMS)?;
    let room = key("room", true)?;
    host.call(&room, "setup", serde_json::json!([2, 0])).await?;
    host.text(&room, "/?in=0").await?;

    runs(&host, &room, 1, Duration::from_secs(5)).await?;
    let stored = host.call(&room, "at", serde_json::json!([])).await?;
    assert!(stored.is_number(), "a failed alarm stays set: {stored}");
    assert!(host.memory.alarm(&room).is_some());

    // 2 and then 4 seconds later.
    let ran = runs(&host, &room, 3, Duration::from_secs(15)).await?;
    let retries: Vec<_> = ran.iter().map(|run| run["retry"].clone()).collect();
    assert_eq!(retries, vec![0, 1, 2]);
    assert_eq!(ran[2]["isRetry"], true);
    time::sleep(Duration::from_millis(300)).await;
    assert_eq!(host.memory.alarm(&room), None);
    Ok(())
}

#[tokio::test]
async fn test_an_alarm_set_by_its_handler_runs_again() -> Result {
    let host = host(ALARMS)?;
    let room = key("room", true)?;
    host.call(&room, "setup", serde_json::json!([0, 2])).await?;
    host.text(&room, "/?in=0").await?;
    let ran = runs(&host, &room, 3, Duration::from_secs(5)).await?;
    assert_eq!(ran.len(), 3);
    time::sleep(Duration::from_millis(300)).await;
    assert_eq!(ran.len(), runs_now(&host, &room).await?);
    assert_eq!(
        host.call(&room, "at", serde_json::json!([])).await?,
        serde_json::Value::Null
    );
    Ok(())
}

async fn runs_now(host: &Host, key: &str) -> Result<usize> {
    Ok(runs(host, key, 0, Duration::ZERO).await?.len())
}

#[tokio::test]
async fn test_an_evicted_object_wakes_for_its_alarm() -> Result {
    let host = host(ALARMS)?;
    let room = key("room", true)?;
    host.text(&room, "/?in=900").await?;
    time::sleep(EVICTION_DELAY).await;
    let ran = runs(&host, &room, 1, Duration::from_secs(5)).await?;
    // A new instance ran the handler.
    assert_eq!(ran[0]["constructed"], 2);
    Ok(())
}

#[tokio::test]
async fn test_the_host_that_opens_an_object_schedules_its_stored_alarm() -> Result {
    let first = host(ALARMS)?;
    let room = key("room", true)?;
    first.text(&room, "/?in=800").await?;
    // The shard moves: the first host lets go of it, and a second host on
    // the same worker storage opens the object.
    first.disown()?;
    let second = host_on(ALARMS, first.memory.clone(), first.id)?;
    assert_eq!(
        second.call(&room, "runs", serde_json::json!([])).await?,
        serde_json::json!([])
    );
    let ran = runs(&second, &room, 1, Duration::from_secs(5)).await?;
    assert_eq!(ran.len(), 1);
    Ok(())
}

#[tokio::test]
async fn test_the_last_try_of_a_failing_alarm_clears_it() -> Result {
    let host = host(ALARMS)?;
    let room = key("room", true)?;
    host.call(&room, "setup", serde_json::json!([99, 0]))
        .await?;
    host.text(&room, "/?in=0").await?;
    runs(&host, &room, 1, Duration::from_secs(5)).await?;
    let answer = host
        .event(
            &room,
            ObjectEvent::Alarm(AlarmRun {
                retry: 6,
                last: true,
            }),
        )
        .await?;
    assert!(matches!(answer, Answer::Failed), "the handler still fails");
    assert_eq!(
        host.call(&room, "at", serde_json::json!([])).await?,
        serde_json::Value::Null
    );
    assert_eq!(host.memory.alarm(&room), None);
    Ok(())
}

#[tokio::test]
async fn test_deleting_a_key_starts_its_storage_and_alarm_again() -> Result {
    let host = host(ALARMS)?;
    let room = key("room", true)?;
    host.call(&room, "setup", serde_json::json!([0, 0])).await?;
    host.text(&room, "/?in=60000").await?;
    assert!(host.memory.alarm(&room).is_some());

    let deleted = response(host.event(&room, ObjectEvent::Delete).await?)?;
    assert_eq!(deleted.status, 200);
    assert_eq!(host.memory.alarm(&room), None);
    assert_eq!(
        host.call(&room, "at", serde_json::json!([])).await?,
        serde_json::Value::Null
    );
    let state = host.call(&room, "runs", serde_json::json!([])).await?;
    assert_eq!(state, serde_json::json!([]));

    // The worker's copy is the empty database the deletion committed, whole.
    time::sleep(EVICTION_DELAY).await;
    fs::remove_dir_all(host.data.path().join("durables"))?;
    assert_eq!(
        host.call(&room, "at", serde_json::json!([])).await?,
        serde_json::Value::Null
    );
    host.call(&room, "setup", serde_json::json!([1, 1])).await?;
    Ok(())
}

#[tokio::test]
async fn test_a_failed_exclusive_section_resets_its_object() -> Result {
    let host = host(
        r#"
        let constructed = 0;
        export class Room {
            constructor(ctx) { this.ctx = ctx; constructed++; }
            async fetch(request) {
                const path = new URL(request.url).pathname;
                if (path === "/nested") {
                    return new Response(await this.ctx.exclusive(async () =>
                        await this.ctx.exclusive(async () => "inner")));
                }
                if (path === "/fail") {
                    await this.ctx.exclusive(async () => { throw new Error("broken"); });
                }
                return new Response(String(constructed));
            }
        }
        "#,
    )?;
    let room = key("room", true)?;
    assert_eq!(host.text(&room, "/nested").await?, "inner");
    assert_eq!(host.text(&room, "/").await?, "1");
    let failed = host.send(&room, get("/fail")).await?;
    assert!(
        !matches!(failed, Answer::Response(_)),
        "the failed section answered"
    );
    // The next request meets a new instance.
    assert_eq!(host.text(&room, "/").await?, "2");
    Ok(())
}

// Answers with streams: `/count` writes before each of its three pieces,
// `/ticks` goes on until its client leaves, and `/relay` passes on the ticks
// of another object.
const STREAMS: &str = r#"
    const bytes = (value) => new TextEncoder().encode(`${value}`);
    const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
    let constructed = 0;
    export class Room {
        constructor(ctx, env) {
            this.ctx = ctx;
            this.env = env;
            constructed++;
        }

        fetch(request) {
            const { pathname, searchParams } = new URL(request.url);
            const storage = this.ctx.storage;
            if (pathname === "/count") {
                return new Response(new ReadableStream({
                    pull(controller) {
                        const count = (storage.get("count") ?? 0) + 1;
                        storage.put("count", count);
                        controller.enqueue(bytes(count));
                        if (count === 3) controller.close();
                    },
                }, { highWaterMark: 0 }));
            }
            if (pathname === "/relay") {
                return this.env.ROOMS.get(searchParams.get("to")).fetch("/ticks");
            }
            if (pathname === "/ticks") {
                return new Response(new ReadableStream({
                    async pull(controller) {
                        await sleep(50);
                        controller.enqueue(bytes("t"));
                    },
                    cancel: () => storage.put("left", (storage.get("left") ?? 0) + 1),
                }));
            }
            return new Response(`${storage.get("count") ?? 0} ${constructed} ${storage.get("left") ?? 0}`);
        }
    }
"#;

impl Host {
    // The body of an answer that the object streams.
    async fn stream(&self, key: &str, path: &str) -> Result<Stream> {
        let answered = response(self.send(key, get(path)).await?)?;
        match answered.body {
            Body::Stream(stream) => Ok(stream),
            Body::Whole(_) => Err(Unexpected("the answer is not a stream").into()),
        }
    }
}

async fn piece(stream: &mut Stream) -> Result<Option<String>> {
    let frame = time::timeout(ANSWER_TIMEOUT, stream.frame()).await?;
    let data = frame.transpose()?.and_then(|frame| frame.into_data().ok());
    Ok(data.map(|data| String::from_utf8_lossy(&data).into_owned()))
}

#[tokio::test]
async fn test_each_piece_waits_for_the_commits_before_it() -> Result {
    let host = host(STREAMS)?;
    let room = key("room", true)?;
    let mut stream = host.stream(&room, "/count").await?;
    assert_eq!(piece(&mut stream).await?.as_deref(), Some("1"));
    host.memory.hold(true);
    // The second piece may have left before the hold.
    let mut next = piece(&mut stream).now_or_never();
    if next.is_some() {
        next = piece(&mut stream).now_or_never();
    }
    assert!(next.is_none(), "a piece left before its commit");
    let held = time::timeout(Duration::from_millis(300), stream.frame()).await;
    assert!(held.is_err(), "a piece left before its commit");
    host.memory.hold(false);
    while piece(&mut stream).await?.is_some() {}
    assert!(host.text(&room, "/").await?.starts_with("3 "));
    Ok(())
}

#[tokio::test]
async fn test_a_refused_commit_breaks_the_answer_off_before_its_piece() -> Result {
    let host = host(STREAMS)?;
    let room = key("room", true)?;
    host.text(&room, "/").await?;
    host.memory.refuse(true);
    let mut stream = match host.send(&room, get("/count")).await? {
        // The first piece is written after the answer, so either may meet
        // the refusal.
        Answer::Reset(_) => return Ok(()),
        answer => match response(answer)?.body {
            Body::Stream(stream) => stream,
            Body::Whole(_) => return Err(Unexpected("the answer is not a stream").into()),
        },
    };
    assert!(piece(&mut stream).await.is_err());
    host.memory.refuse(false);
    assert!(host.text(&room, "/").await?.starts_with("0 "));
    Ok(())
}

#[tokio::test]
async fn test_an_object_that_streams_serves_others_and_stays_awake() -> Result {
    let host = host(STREAMS)?;
    let room = key("room", true)?;
    let mut stream = host.stream(&room, "/ticks").await?;
    assert_eq!(piece(&mut stream).await?.as_deref(), Some("t"));
    assert_eq!(host.text(&room, "/").await?, "0 1 0");
    let until = time::Instant::now() + EVICTION_DELAY;
    while time::Instant::now() < until {
        assert_eq!(piece(&mut stream).await?.as_deref(), Some("t"));
    }
    assert_eq!(host.text(&room, "/").await?, "0 1 0");
    Ok(())
}

#[tokio::test]
async fn test_an_answer_streams_from_one_object_through_another() -> Result {
    let host = host(STREAMS)?;
    let near = key("near", true)?;
    let far = key("other", true)?;
    let mut stream = host.stream(&near, &format!("/relay?to={far}")).await?;
    for _ in 0..3 {
        assert_eq!(piece(&mut stream).await?.as_deref(), Some("t"));
    }
    assert_eq!(host.text(&far, "/").await?, "0 2 0");
    drop(stream);
    time::sleep(Duration::from_millis(300)).await;
    assert!(host.text(&far, "/").await?.ends_with(" 1"));
    Ok(())
}

#[tokio::test]
async fn test_an_endless_answer_gives_way_to_a_move() -> Result {
    let host = host(STREAMS)?;
    let mut waits = Vec::new();
    let rooms = [key("a", true)?, key("b", true)?];
    for room in &rooms {
        waits.push(host.stream(room, "/ticks").await?);
    }
    host.deploy(&STREAMS.replace("${constructed}", "new ${constructed}"))?;
    let started = time::Instant::now();
    let (moved, deleted) = tokio::join!(
        host.text(&rooms[0], "/"),
        host.event(&rooms[1], ObjectEvent::Delete)
    );
    assert_eq!(moved?, "0 new 1 1");
    assert!(matches!(deleted?, Answer::Response(_)));
    assert!(started.elapsed() > Duration::from_secs(5));
    for mut stream in waits {
        let mut read = piece(&mut stream).await;
        while matches!(read, Ok(Some(_))) {
            read = piece(&mut stream).await;
        }
        assert!(read.is_err(), "an answer that was cut short looks whole");
    }
    Ok(())
}
