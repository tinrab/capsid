//! Compare independent operation authority mechanisms on a real controller schema.

use rusqlite::{
    Connection, Transaction, TransactionBehavior,
    backup::Backup,
    params,
    session::{ConflictAction, Session},
    types::ValueRef,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    error::Error,
    fs,
    io::Cursor,
    path::{Path, PathBuf},
    time::Instant,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const INSTANCE: &str = "ffffffff-0000-4000-8000-000000000001";
const ATTEMPT: &str = "ffffffff-0000-4000-8000-000000000002";
const CREATE: &str = "ffffffff-0000-4000-8000-000000000003";
const STOP: &str = "ffffffff-0000-4000-8000-000000000004";
const START: &str = "ffffffff-0000-4000-8000-000000000005";
const REJECT: &str = "ffffffff-0000-4000-8000-000000000006";
const NEXT_ATTEMPT: &str = "ffffffff-0000-4000-8000-000000000007";

// Both objects borrow the outer connection. No self-referential structure or
// unsafe code is needed to capture a changeset before committing its transaction.
struct Captured<'a> {
    transaction: Transaction<'a>,
    session: Session<'a>,
}
impl<'a> Captured<'a> {
    fn begin(connection: &'a Connection) -> Result<Self> {
        let mut session = Session::new(connection)?;
        session.attach::<&str>(None)?;
        let transaction = Transaction::new_unchecked(connection, TransactionBehavior::Immediate)?;
        Ok(Self {
            transaction,
            session,
        })
    }
    fn changes(&mut self) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.session.changeset_strm(&mut bytes)?;
        Ok(bytes)
    }
}

fn copy(source: &Connection, path: &Path) -> Result<Connection> {
    let mut destination = Connection::open(path)?;
    Backup::new(source, &mut destination)?.run_to_completion(
        64,
        std::time::Duration::from_millis(1),
        None,
    )?;
    Ok(destination)
}

fn quoted(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

fn state(connection: &Connection) -> Result<String> {
    let tables = connection.prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")?
        .query_map([], |row| row.get::<_, String>(0))?.collect::<std::result::Result<Vec<_>,_>>()?;
    let mut hash = Sha256::new();
    for table in tables {
        hash.update(table.as_bytes());
        let columns = connection
            .prepare(&format!("PRAGMA table_info({})", quoted(&table)))?
            .query_map([], |row| {
                Ok((row.get::<_, String>(1)?, row.get::<_, i64>(5)?))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let mut keys: Vec<_> = columns.iter().filter(|(_, key)| *key > 0).collect();
        keys.sort_by_key(|(_, key)| *key);
        if keys.is_empty() {
            return Err(
                format!("session replication requires a declared primary key: {table}").into(),
            );
        }
        let order = keys
            .iter()
            .map(|(name, _)| quoted(name))
            .collect::<Vec<_>>()
            .join(",");
        let mut query = connection.prepare(&format!(
            "SELECT * FROM {} ORDER BY {order}",
            quoted(&table)
        ))?;
        let mut rows = query.query([])?;
        while let Some(row) = rows.next()? {
            hash.update([255]);
            for index in 0..columns.len() {
                match row.get_ref(index)? {
                    ValueRef::Null => hash.update([0]),
                    ValueRef::Integer(value) => {
                        hash.update([1]);
                        hash.update(value.to_le_bytes());
                    }
                    ValueRef::Real(value) => {
                        hash.update([2]);
                        hash.update(value.to_bits().to_le_bytes());
                    }
                    ValueRef::Text(value) | ValueRef::Blob(value) => {
                        hash.update([if matches!(row.get_ref(index)?, ValueRef::Text(_)) {
                            3
                        } else {
                            4
                        }]);
                        hash.update((value.len() as u64).to_le_bytes());
                        hash.update(value);
                    }
                }
            }
        }
    }
    Ok(format!("{:x}", hash.finalize()))
}

fn operation(connection: &Connection, request: &str, action: &str) -> Result<()> {
    let mut instance: Value = if action == "create" {
        serde_json::from_str(&connection.query_row(
            "SELECT record FROM instances LIMIT 1",
            [],
            |row| row.get::<_, String>(0),
        )?)?
    } else {
        serde_json::from_str(&connection.query_row(
            "SELECT record FROM instances WHERE id=?1",
            [INSTANCE],
            |row| row.get::<_, String>(0),
        )?)?
    };
    let mut receipt: Value = serde_json::from_str(&connection.query_row(
        "SELECT record FROM operations LIMIT 1",
        [],
        |row| row.get::<_, String>(0),
    )?)?;
    let op = format!("eeeeeeee{}", &request[8..]);
    if action == "start" {
        let previous =
            json!({"id":instance["attempt"],"instance":INSTANCE,"observed":instance["observed"]});
        connection.execute(
            "INSERT INTO attempt_history(id,instance,record) VALUES(?1,?2,?3)",
            params![ATTEMPT, INSTANCE, serde_json::to_string(&previous)?],
        )?;
        instance["previous_attempt"] = json!(ATTEMPT);
    } else if action == "create" {
        instance["previous_attempt"] = Value::Null;
        instance["completion"] = Value::Null;
    }
    let attempt = if action == "start" {
        NEXT_ATTEMPT
    } else {
        ATTEMPT
    };
    instance["id"] = json!(INSTANCE);
    instance["attempt"] = json!(attempt);
    instance["operation"] = json!(op);
    instance["spec"]["name"] = json!("authority-probe");
    instance["desired"] = json!(if action == "stop" {
        "stopped"
    } else {
        "running"
    });
    instance["observed"] = if action == "stop" {
        json!({"kind":"stopped","outcome":null})
    } else {
        json!({"kind":"pending","stage":"preparation"})
    };
    receipt["id"] = json!(op);
    receipt["request"] = json!(request);
    receipt["instance"] = json!(INSTANCE);
    receipt["attempt"] = json!(attempt);
    receipt["action"] = json!(action);
    receipt["state"] = json!({"kind":if action == "stop" {"complete"} else {"pending"}});
    if action == "create" {
        connection.execute("INSERT INTO instances(id,name,creation_request,record) VALUES(?1,'authority-probe',?2,?3)",params![INSTANCE,request,serde_json::to_string(&instance)?])?;
    } else {
        connection.execute(
            "UPDATE instances SET record=?1 WHERE id=?2",
            params![serde_json::to_string(&instance)?, INSTANCE],
        )?;
    }
    connection.execute(
        "INSERT INTO operations(id,request,record) VALUES(?1,?2,?3)",
        params![op, request, serde_json::to_string(&receipt)?],
    )?;
    Ok(())
}

fn replay(base: &Connection, journal: &Connection, path: &Path) -> Result<Connection> {
    let recovered = copy(base, path)?;
    let transaction = Transaction::new_unchecked(&recovered, TransactionBehavior::Immediate)?;
    let rows = journal
        .prepare("SELECT payload,sha256 FROM accepted ORDER BY sequence")?
        .query_map([], |row| {
            Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    for (bytes, digest) in rows {
        if format!("{:x}", Sha256::digest(&bytes)) != digest {
            return Err("authority payload checksum mismatch".into());
        }
        transaction.apply_strm(&mut Cursor::new(bytes), None::<fn(&str) -> bool>, |_, _| {
            ConflictAction::SQLITE_CHANGESET_ABORT
        })?;
    }
    transaction.commit()?;
    Ok(recovered)
}

fn append(journal: &Connection, bytes: &[u8]) -> Result<()> {
    let transaction = Transaction::new_unchecked(journal, TransactionBehavior::Immediate)?;
    transaction.execute(
        "INSERT INTO accepted(payload,sha256) VALUES(?1,?2)",
        params![bytes, format!("{:x}", Sha256::digest(bytes))],
    )?;
    transaction.commit()?;
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [source, output] = args.as_slice() else {
        return Err(
            "usage: cell-recovery-authority-probe SOURCE_DATABASE NEW_OUTPUT_DIRECTORY".into(),
        );
    };
    let output = PathBuf::from(output);
    use std::os::unix::fs::DirBuilderExt;
    fs::DirBuilder::new().mode(0o700).create(&output)?;
    let source = Connection::open_with_flags(source, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let base = copy(&source, &output.join("base.db"))?;
    let source_rows: i64 =
        source.query_row("SELECT count(*) FROM instances", [], |row| row.get(0))?;
    let mut results = Vec::new();
    // Current worker/configuration records contain execution identity and a spec,
    // but no original operation request ID. Quarantine is safe and cannot adopt.
    results.push(json!({"approach":"worker_configuration_only","automatic_recovery":false,"reason":"request receipts and desired-state ordering are absent"}));

    let source = copy(&base, &output.join("snapshot-source.db"))?;
    let mut snapshot_bytes = 0u64;
    let started = Instant::now();
    for (number, (request, action)) in [(CREATE, "create"), (STOP, "stop")].iter().enumerate() {
        let transaction = Transaction::new_unchecked(&source, TransactionBehavior::Immediate)?;
        operation(&transaction, request, action)?;
        transaction.commit()?;
        let path = output.join(format!("accepted-snapshot-{number}.db"));
        copy(&source, &path)?;
        snapshot_bytes += fs::metadata(&path)?.len();
        // Acceptance and effects are permitted only after this publication.
    }
    let snapshot_state = state(&source)?;
    let recovered_snapshot = Connection::open(output.join("accepted-snapshot-1.db"))?;
    assert_eq!(state(&recovered_snapshot)?, snapshot_state);
    assert_eq!(
        recovered_snapshot.query_row(
            "SELECT request FROM operations WHERE request=?1",
            [STOP],
            |row| row.get::<_, String>(0)
        )?,
        STOP
    );
    results.push(json!({"approach":"synchronous_full_snapshots_before_acknowledgement","mechanism_rebuild_succeeded":true,"preserves_receipts_and_stop":true,"operations":2,"copied_bytes":snapshot_bytes,"seconds":started.elapsed().as_secs_f64()}));

    let source = copy(&base, &output.join("journal-source.db"))?;
    let journal = Connection::open(output.join("authority.db"))?;
    journal.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; CREATE TABLE accepted(sequence INTEGER PRIMARY KEY,payload BLOB NOT NULL,sha256 TEXT NOT NULL);")?;
    let started = Instant::now();
    let mut payload_bytes = 0usize;
    for (request, action) in [(CREATE, "create"), (STOP, "stop")] {
        let mut transaction = Captured::begin(&source)?;
        operation(&transaction.transaction, request, action)?;
        transaction.transaction.execute_batch("SAVEPOINT discarded; UPDATE instances SET name='discarded-name' WHERE name='authority-probe'; ROLLBACK TO discarded; RELEASE discarded;")?;
        let payload = transaction.changes()?;
        payload_bytes += payload.len();
        append(&journal, &payload)?;
        transaction.transaction.commit()?;
    }
    assert_eq!(state(&source)?, snapshot_state);
    let stopped = state(&source)?;
    assert_eq!(
        source.query_row(
            "SELECT json_extract(record,'$.desired') FROM instances WHERE id=?1",
            [INSTANCE],
            |row| row.get::<_, String>(0)
        )?,
        "stopped"
    );
    for request in [CREATE, STOP] {
        assert_eq!(
            source.query_row(
                "SELECT request FROM operations WHERE request=?1",
                [request],
                |row| row.get::<_, String>(0)
            )?,
            request
        );
    }
    let replayed = replay(&base, &journal, &output.join("replayed.db"))?;
    assert_eq!(state(&replayed)?, stopped);
    // Crash after accepted authority, before the controller projection commit.
    let mut transaction = Captured::begin(&source)?;
    operation(&transaction.transaction, START, "start")?;
    let accepted_start = state(&transaction.transaction)?;
    let payload = transaction.changes()?;
    payload_bytes += payload.len();
    append(&journal, &payload)?;
    transaction.transaction.rollback()?;
    assert_eq!(state(&source)?, stopped);
    let recovered = replay(&base, &journal, &output.join("after-acceptance.db"))?;
    assert_eq!(state(&recovered)?, accepted_start);
    assert_eq!(
        recovered.query_row(
            "SELECT json_extract(record,'$.attempt') FROM instances WHERE id=?1",
            [INSTANCE],
            |row| row.get::<_, String>(0)
        )?,
        NEXT_ATTEMPT
    );
    let again = replay(&base, &journal, &output.join("after-acceptance-again.db"))?;
    assert_eq!(state(&again)?, state(&recovered)?);
    assert_eq!(
        again.query_row(
            "SELECT count(*) FROM operations WHERE request=?1",
            [START],
            |row| row.get::<_, u32>(0)
        )?,
        1
    );
    // A failed independent authority write must never commit its projection.
    journal.execute_batch("PRAGMA query_only=ON")?;
    let mut rejected = Captured::begin(&source)?;
    operation(&rejected.transaction, REJECT, "stop")?;
    assert!(append(&journal, &rejected.changes()?).is_err());
    rejected.transaction.rollback()?;
    assert_eq!(state(&source)?, stopped);
    results.push(json!({"approach":"accepted_sqlite_changesets_before_projection_commit","mechanism_rebuild_succeeded":true,"preserves_receipts_and_stop":true,"operations":3,"payload_bytes":payload_bytes,"seconds":started.elapsed().as_secs_f64(),"accepted_projection_rollback_recovered":true,"savepoint_rollback_preserved":true,"repeat_rebuild_identical":true,"failed_authority_write_prevents_projection_commit":true}));
    let report = json!({"result":"pass","source_instances":source_rows,"source_state_sha256":state(&base)?,"source_schema":base.query_row("PRAGMA user_version",[],|row|row.get::<_,i64>(0))?,"comparisons":results,"scope":"SQLite mechanism prototype on a copied real controller schema; no VMs or controller startup integration; explicit rollback models crash boundaries"});
    fs::write(
        output.join("report.json"),
        serde_json::to_vec_pretty(&report)?,
    )?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}
