use std::{
    collections::VecDeque,
    io::{self, Read, Write},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use capsid_core::{sync::lock, testing::Result};
use capsid_guest::Error;
use capsid_protocol::{DurableClassId, durable::SandboxSeat};
use serde_json::{Value as Json, json};

use super::*;
use crate::local_api::read_head;

const PAGE_SIZE: usize = 4096;

// The key's replicas as the worker shows them: the database the commits
// built, page by page.
#[derive(Default)]
struct Replicas {
    file: Vec<u8>,

    sequence: u64,

    failing: bool,

    noted: Vec<Option<u64>>,

    // The statuses the application answers its alarm with, in turn.
    answers: VecDeque<u16>,

    delivered: usize,
}

#[derive(Clone)]
struct FakeHost {
    seat: SandboxSeat,

    replicas: Arc<Mutex<Replicas>>,
}

impl FakeHost {
    fn new() -> Self {
        Self {
            seat: SandboxSeat {
                class: DurableClassId::new(),
                key: "room-1".to_owned(),
                shard: 3,
                generation: 2,
                storage_mib: 4,
            },
            replicas: Arc::default(),
        }
    }
}

impl Host for FakeHost {
    fn seat(&self) -> Result<SandboxSeat, Error> {
        Ok(self.seat.clone())
    }

    fn load(&self) -> Result<Loaded, Error> {
        let replicas = lock(&self.replicas);
        Ok(Loaded {
            database: (!replicas.file.is_empty()).then(|| replicas.file.clone()),
            sequence: replicas.sequence,
        })
    }

    fn commit(&self, commit: &Commit) -> Result<(), Error> {
        commit.validate()?;
        let mut replicas = lock(&self.replicas);
        if replicas.failing {
            return Err(Error::busy("the replicas are down"));
        }

        if commit.sequence != replicas.sequence + 1
            || commit.generation != self.seat.generation
            || commit.key != self.seat.key
            || commit.shard != self.seat.shard
        {
            return Err(Error::conflict("a commit out of order"));
        }

        let index = |pages: u32| {
            usize::try_from(pages).map_err(|error| Error::invalid("pages").with_source(error))
        };
        let size = index(commit.size_pages)? * PAGE_SIZE;
        replicas.file.resize(size, 0);
        for page in &commit.pages {
            let at = (index(page.number)? - 1) * PAGE_SIZE;
            replicas.file[at..at + PAGE_SIZE].copy_from_slice(&page.data);
        }
        replicas.sequence = commit.sequence;
        Ok(())
    }

    fn note_alarm(&self, alarm_at_ms: Option<u64>) -> Result<(), Error> {
        lock(&self.replicas).noted.push(alarm_at_ms);
        Ok(())
    }

    fn deliver_alarm(&self) -> Result<u16, Error> {
        let mut replicas = lock(&self.replicas);
        replicas.delivered += 1;
        Ok(replicas.answers.pop_front().unwrap_or(200))
    }
}

// A connection from the application: the request it sent, and what the
// agent wrote back.
struct Connection {
    input: io::Cursor<Vec<u8>>,

    output: Vec<u8>,
}

impl Read for Connection {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.input.read(buffer)
    }
}

impl Write for Connection {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.output.write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct Fixture {
    _directory: tempfile::TempDir,

    host: FakeHost,

    storage: Arc<Storage>,
}

impl Fixture {
    fn create() -> Result<Self> {
        Self::with(FakeHost::new())
    }

    // A sandbox of the key on a disk of its own, as after a move.
    fn with(host: FakeHost) -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let storage = Storage::new(Box::new(host.clone()), directory.path());
        // The tests step the alarm loop themselves; a thread of its own would
        // race them for the deliveries.
        storage.alarms_started.store(true, Ordering::Release);
        Ok(Self {
            _directory: directory,
            host,
            storage,
        })
    }

    fn request(&self, method: &str, path: &str, body: Option<&Json>) -> Result<(u16, Json)> {
        let body = body
            .map(serde_json::to_vec)
            .transpose()?
            .unwrap_or_default();
        let mut bytes = format!(
            "{method} {path} HTTP/1.1\r\nhost: localhost\r\ncontent-length: {}\r\n\r\n",
            body.len()
        )
        .into_bytes();
        bytes.extend_from_slice(&body);
        let mut connection = Connection {
            input: io::Cursor::new(bytes),
            output: Vec::new(),
        };
        let head = read_head(&mut connection)?;
        assert!(serves(&head), "{path} is the agent's");
        serve(&self.storage, &head, &mut connection);

        let mut headers = [httparse::EMPTY_HEADER; 16];
        let mut response = httparse::Response::new(&mut headers);
        let httparse::Status::Complete(length) = response.parse(&connection.output)? else {
            return Err("a partial response".into());
        };
        let status = response.code.ok_or("no status")?;
        let body = &connection.output[length..];
        let json = if body.is_empty() {
            Json::Null
        } else {
            serde_json::from_slice(body)?
        };
        Ok((status, json))
    }

    fn sql(&self, statements: Json) -> Result<(u16, Json)> {
        self.request(
            "POST",
            "/v1/storage/sql",
            Some(&json!({ "statements": statements })),
        )
    }
}

#[test]
fn test_statements_run_in_one_transaction_and_their_rows_outlive_the_sandbox() -> Result {
    let fixture = Fixture::create()?;
    let (status, answer) = fixture.sql(json!([
        {"sql": "CREATE TABLE rows (id INTEGER PRIMARY KEY, name TEXT, data BLOB)"},
        {"sql": "INSERT INTO rows (name, data) VALUES (?1, ?2)", "params": ["first", {"blob": "AAEC"}]},
        {"sql": "INSERT INTO rows (name) VALUES (?1)", "params": ["second"]},
        {"sql": "SELECT id, name, data FROM rows ORDER BY id"}
    ]))?;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(
        answer["results"][3],
        json!({
            "columns": ["id", "name", "data"],
            "rows": [[1, "first", {"blob": "AAEC"}], [2, "second", null]]
        })
    );
    // The schema's commit, then the batch's.
    assert_eq!(lock(&fixture.host.replicas).sequence, 2);

    // A statement that fails rolls back the whole batch.
    let (status, _) = fixture.sql(json!([
        {"sql": "INSERT INTO rows (name) VALUES ('third')"},
        {"sql": "INSERT INTO missing VALUES (1)"}
    ]))?;
    assert_eq!(status, 400);
    let (status, _) = fixture.sql(json!([{"sql": "SELECT * FROM _capsid_kv"}]))?;
    assert_eq!(status, 400);
    // Reads commit nothing.
    fixture.sql(json!([{"sql": "SELECT count(*) FROM rows"}]))?;
    assert_eq!(lock(&fixture.host.replicas).sequence, 2);

    // The key's next sandbox, on another disk, loads what the replicas hold.
    let next = Fixture::with(fixture.host.clone())?;
    let (_, answer) = next.sql(json!([{"sql": "SELECT name FROM rows ORDER BY id"}]))?;
    assert_eq!(answer["results"][0]["rows"], json!([["first"], ["second"]]));
    let (status, _) = next.sql(json!([{"sql": "INSERT INTO rows (name) VALUES ('third')"}]))?;
    assert_eq!(status, 200);
    assert_eq!(lock(&fixture.host.replicas).sequence, 3);
    Ok(())
}

#[test]
fn test_a_write_the_replicas_refuse_answers_503_and_reloads_the_database() -> Result {
    let fixture = Fixture::create()?;
    let (status, _) = fixture.request("PUT", "/v1/storage/kv/greeting", Some(&json!("hello")))?;
    assert_eq!(status, 204);

    lock(&fixture.host.replicas).failing = true;
    let (status, _) = fixture.request("PUT", "/v1/storage/kv/lost", Some(&json!({"n": 1})))?;
    assert_eq!(status, 503);
    // The local database went with the failed commit; the next request
    // loads what the replicas acknowledged, without the refused write.
    let (status, value) = fixture.request("GET", "/v1/storage/kv/greeting", None)?;
    assert_eq!((status, value), (200, json!("hello")));
    let (status, _) = fixture.request("GET", "/v1/storage/kv/lost", None)?;
    assert_eq!(status, 404);
    lock(&fixture.host.replicas).failing = false;
    let (status, _) = fixture.request("PUT", "/v1/storage/kv/kept", Some(&json!(1)))?;
    assert_eq!(status, 204);
    Ok(())
}

#[test]
fn test_values_are_listed_by_prefix_and_deleted() -> Result {
    let fixture = Fixture::create()?;
    for (key, value) in [
        ("user:1", json!({"name": "ada"})),
        ("user:2", json!(2)),
        ("other", json!(null)),
    ] {
        fixture.request("PUT", &format!("/v1/storage/kv/{key}"), Some(&value))?;
    }
    fixture.request("PUT", "/v1/storage/kv/with%20space", Some(&json!(true)))?;

    let (status, listed) = fixture.request("GET", "/v1/storage/kv?prefix=user%3A&limit=5", None)?;
    assert_eq!(status, 200);
    assert_eq!(
        listed,
        json!({"entries": [
            {"key": "user:1", "value": {"name": "ada"}},
            {"key": "user:2", "value": 2}
        ]})
    );
    let (_, value) = fixture.request("GET", "/v1/storage/kv/with%20space", None)?;
    assert_eq!(value, json!(true));

    let (_, deleted) = fixture.request("DELETE", "/v1/storage/kv/user:1", None)?;
    assert_eq!(deleted, json!({"deleted": true}));
    let (_, deleted) = fixture.request("DELETE", "/v1/storage/kv/user:1", None)?;
    assert_eq!(deleted, json!({"deleted": false}));
    Ok(())
}

#[test]
fn test_only_the_storage_paths_stay_in_the_guest() -> Result {
    for (path, ours) in [
        ("/v1/storage/sql", true),
        ("/v1/storage/kv", true),
        ("/v1/storage/kv/key", true),
        ("/v1/alarm", true),
        ("/v1/storage/kvx", false),
        ("/v1/storage/commits", false),
        ("/v1/storage/database", false),
        ("/v1/self", false),
    ] {
        let request = format!("GET {path} HTTP/1.1\r\nhost: localhost\r\n\r\nrest");
        let mut connection = Connection {
            input: io::Cursor::new(request.clone().into_bytes()),
            output: Vec::new(),
        };
        let head = read_head(&mut connection)?;
        assert_eq!(serves(&head), ours, "{path}");
        // What goes to the host is what the application sent.
        assert_eq!(head.bytes, request.as_bytes());
    }
    Ok(())
}

fn wall() -> u64 {
    millis(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default(),
    )
}

#[test]
fn test_an_alarm_is_delivered_when_due_and_retried_with_backoff() -> Result {
    let fixture = Fixture::create()?;
    let later = wall() + 60_000;
    let (status, _) = fixture.request("PUT", "/v1/alarm", Some(&json!({"time": later})))?;
    assert_eq!(status, 204);
    let (_, alarm) = fixture.request("GET", "/v1/alarm", None)?;
    assert_eq!(alarm, json!({"time": later}));
    assert_eq!(lock(&fixture.host.replicas).noted, vec![None]);

    // Not yet due: the loop sleeps until it is.
    let mut delivery = Delivery::default();
    let start = Instant::now();
    let wait = fixture.storage.alarm_step(&mut delivery, start)?;
    assert!(wait > Duration::from_secs(50) && wait <= Duration::from_secs(60));

    // Due, and refused twice, then taken.
    fixture.storage.set_alarm(Some(wall() - 1))?;
    lock(&fixture.host.replicas).answers = VecDeque::from([500, 503]);
    assert_eq!(
        fixture.storage.alarm_step(&mut delivery, start)?,
        ALARM_BACKOFF
    );
    // Before the backoff passes, nothing is sent.
    assert_eq!(
        fixture.storage.alarm_step(&mut delivery, start)?,
        ALARM_BACKOFF
    );
    assert_eq!(
        fixture
            .storage
            .alarm_step(&mut delivery, start + ALARM_BACKOFF)?,
        ALARM_BACKOFF * 2
    );
    fixture
        .storage
        .alarm_step(&mut delivery, start + ALARM_BACKOFF * 3)?;
    assert_eq!(lock(&fixture.host.replicas).delivered, 3);
    assert_eq!(fixture.storage.alarm()?, None);
    assert_eq!(
        fixture.storage.alarm_step(&mut delivery, start)?,
        ALARM_RECHECK
    );
    Ok(())
}

#[test]
fn test_an_alarm_the_sandbox_never_takes_is_dropped() -> Result {
    let fixture = Fixture::create()?;
    fixture.storage.set_alarm(Some(wall() - 1))?;
    lock(&fixture.host.replicas).answers = VecDeque::from([500; 6]);
    let mut delivery = Delivery::default();
    let mut now = Instant::now();
    for _ in 0..ALARM_ATTEMPTS {
        now += fixture.storage.alarm_step(&mut delivery, now)?;
    }
    assert_eq!(lock(&fixture.host.replicas).delivered, 6);
    assert_eq!(fixture.storage.alarm()?, None);
    Ok(())
}
