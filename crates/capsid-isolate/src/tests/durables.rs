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
    invocation::{Answer, HttpRequest, HttpResponse, ObjectEvent},
    sockets::Sockets,
    storage::{CommitError, Committer, Pending, Stored},
    tests::{ANSWER_TIMEOUT, HEAP_MIB, Unexpected, body, esm, response, version},
};

const SHARDS: u16 = 4;

// The shard this host does not own.
const FOREIGN_SHARD: u16 = 3;

const IDLE_TIMEOUT: Duration = Duration::from_millis(200);

// How long a sweep may take to find an object past `IDLE_TIMEOUT`.
const EVICTION_TIMEOUT: Duration = Duration::from_secs(20);

const EVICTION_POLL_INTERVAL: Duration = Duration::from_millis(20);

// A worker's copy of each object: its database file, last sequence, and the
// alarm its last commit carried.
#[derive(Default)]
struct Copies {
    files: Mutex<HashMap<String, (Vec<u8>, u64)>>,

    alarms: Mutex<HashMap<String, Option<UnixMillis>>>,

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
    pub(crate) fn alarm(&self, key: &str) -> Option<UnixMillis> {
        lock(&self.copies.alarms).get(key).copied().flatten()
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
            lock(&copies.alarms).insert(commit.key.clone(), commit.alarm_at);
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

    // Waits until the host keeps `count` files of its one object: only the
    // database once it is evicted, since a closed one has no log beside it.
    pub(crate) async fn keeps(&self, count: usize) -> Result {
        let shards = self.data.path().join("durables").join(self.id.to_string());
        let files = || -> Result<usize> {
            let mut files = 0;
            for shard in fs::read_dir(&shards)? {
                files += fs::read_dir(shard?.path())?.count();
            }
            Ok(files)
        };
        time::timeout(EVICTION_TIMEOUT, async {
            while files()? != count {
                time::sleep(EVICTION_POLL_INTERVAL).await;
            }
            Ok(())
        })
        .await?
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
    host.keeps(1).await?;
    assert_eq!(host.text(&room, "/").await?, "3 3 2");
    assert_eq!(host.memory.loads(), 1);

    // Without a local file, it opens from the worker's copy.
    host.keeps(1).await?;
    fs::remove_dir_all(host.data.path().join("durables"))?;
    assert_eq!(host.text(&room, "/").await?, "4 4 3");
    assert_eq!(host.memory.loads(), 2);
    Ok(())
}

#[tokio::test]
async fn test_a_shard_that_leaves_the_host_takes_its_local_databases() -> Result {
    let host = host(COUNTER)?;
    host.text(&key("room", true)?, "/").await?;
    host.keeps(1).await?;

    host.disown()?;
    host.keeps(0).await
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
    host.keeps(1).await?;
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
