use std::{collections::BTreeMap, fs, io::Write, os::unix::fs::OpenOptionsExt, path::Path};

use capsid_authority::Authority;
use capsid_host::{StateLayout, secret::MAX_SECRET_BYTES};
use capsid_model::{ProjectId, SecretReference};

use rusqlite::ToSql;

use crate::{
    NewInstance,
    controller::secrets::*,
    scope::Scope,
    testing::{self, Result},
};

fn key(root: &Path, byte: u8) -> Result<HostKey> {
    let path = root.join(format!("key-{byte}"));
    let mut file = fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&path)?;
    file.write_all(&[byte; 32])?;
    Ok(HostKey::load(&path)?)
}

#[test]
fn test_replay_after_update_reopen_and_projection_loss_preserves_original_revisions() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let key = key(root.path(), 7)?;
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let create = RequestId::new();
    let first = store.put_secret(create, &key, "database", None, b"first-credential")?;
    let update = RequestId::new();
    let second = store.put_secret(
        update,
        &key,
        "database",
        Some(first.reference),
        b"second-credential",
    )?;
    assert_eq!(second.reference.id, first.reference.id);
    assert_eq!(second.reference.revision.get(), 2);
    assert_eq!(
        store.put_secret(create, &key, "database", None, b"first-credential")?,
        first
    );
    assert_eq!(store.get_secret("database")?, Some(second.clone()));
    assert_eq!(
        store
            .resolve_secret(&key, Scope::All, first.reference)?
            .expose(),
        b"first-credential"
    );
    drop(store);
    let store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store
            .resolve_secret(&key, Scope::All, second.reference)?
            .expose(),
        b"second-credential"
    );
    drop(store);
    fs::remove_file(&path)?;
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(store.get_secret("database")?, Some(second.clone()));
    assert_eq!(
        store.put_secret(create, &key, "database", None, b"first-credential")?,
        first
    );
    assert_eq!(
        store.put_secret(
            update,
            &key,
            "database",
            Some(first.reference),
            b"second-credential"
        )?,
        second
    );
    assert_eq!(
        store
            .resolve_secret(&key, Scope::All, first.reference)?
            .expose(),
        b"first-credential"
    );
    Ok(())
}

#[test]
fn test_changed_replay_and_stale_updates_cannot_advance_or_rewind_the_catalogue() -> Result {
    let root = tempfile::tempdir()?;
    let key = key(root.path(), 7)?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    let request = RequestId::new();
    let first = store.put_secret(request, &key, "credential", None, b"original-value")?;
    for (name, expected, value) in [
        ("credential", None, b"different-value".as_slice()),
        ("other-name", None, b"original-value".as_slice()),
        (
            "credential",
            Some(first.reference),
            b"original-value".as_slice(),
        ),
    ] {
        assert!(matches!(
            store.put_secret(request, &key, name, expected, value),
            Err(StoreError::Conflict(_))
        ));
    }
    assert!(
        store
            .put_secret(
                RequestId::new(),
                &key,
                "credential",
                None,
                b"unconditional-update"
            )
            .is_err()
    );
    assert!(
        store
            .put_secret(
                RequestId::new(),
                &key,
                "absent",
                Some(first.reference),
                b"new-value"
            )
            .is_err()
    );
    let second = store.put_secret(
        RequestId::new(),
        &key,
        "credential",
        Some(first.reference),
        b"updated-value",
    )?;
    assert!(
        store
            .put_secret(
                RequestId::new(),
                &key,
                "credential",
                Some(first.reference),
                b"stale-update"
            )
            .is_err()
    );
    assert_eq!(store.get_secret("credential")?, Some(second));
    assert_eq!(store.get_secret("other-name")?, None);
    let count: i64 =
        store
            .connection
            .query_row("SELECT count(*) FROM managed_secret_revisions", [], |row| {
                row.get(0)
            })?;
    assert_eq!(count, 2);
    Ok(())
}

#[test]
fn test_wrong_key_cannot_create_a_new_name_update_replay_or_resolve() -> Result {
    let root = tempfile::tempdir()?;
    let correct = key(root.path(), 7)?;
    let wrong = key(root.path(), 8)?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    let request = RequestId::new();
    let first = store.put_secret(request, &correct, "credential", None, b"value")?;
    assert!(
        store
            .put_secret(RequestId::new(), &wrong, "another", None, b"value")
            .is_err()
    );
    assert!(
        store
            .put_secret(
                RequestId::new(),
                &wrong,
                "credential",
                Some(first.reference),
                b"new-value"
            )
            .is_err()
    );
    assert!(
        store
            .put_secret(request, &wrong, "credential", None, b"value")
            .is_err()
    );
    assert!(
        store
            .resolve_secret(&wrong, Scope::All, first.reference)
            .is_err()
    );
    assert_eq!(store.get_secret("another")?, None);
    assert_eq!(store.get_secret("credential")?, Some(first));
    Ok(())
}

#[test]
fn test_accepted_history_and_sqlite_files_never_contain_plaintext_or_host_key() -> Result {
    let root = tempfile::tempdir()?;
    let database = root.path().join("state");
    fs::create_dir(&database)?;
    let key = key(root.path(), 0xa7)?;
    let mut store = ControllerStore::open(&Authority::isolated(&database.controller_db())?)?;
    let marker = b"CAPSID-PRIVATE-SENTINEL-670f367d-6c6e-45b3-8319-27401403d2f8";
    let item = store.put_secret(RequestId::new(), &key, "credential", None, marker)?;
    assert_eq!(
        store
            .resolve_secret(&key, Scope::All, item.reference)?
            .expose(),
        marker
    );
    assert!(
        !serde_json::to_vec(&item)?
            .windows(marker.len())
            .any(|window| window == marker)
    );
    for entry in fs::read_dir(&database)? {
        let entry = entry?;
        assert!(entry.file_type()?.is_file());
        let bytes = fs::read(entry.path())?;
        assert!(
            !bytes.windows(marker.len()).any(|window| window == marker),
            "plaintext in {:?}",
            entry.file_name()
        );
        assert!(
            !bytes.windows(32).any(|window| window == [0xa7; 32]),
            "host key in {:?}",
            entry.file_name()
        );
    }
    Ok(())
}

#[test]
fn test_tampered_ciphertext_and_missing_key_binding_fail_closed() -> Result {
    let root = tempfile::tempdir()?;
    let key = key(root.path(), 7)?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    let item = store.put_secret(RequestId::new(), &key, "credential", None, b"value")?;
    store.connection.execute_unreplicated(
        "UPDATE managed_secret_revisions SET envelope=zeroblob(41)",
        [],
    )?;
    assert!(
        store
            .resolve_secret(&key, Scope::All, item.reference)
            .is_err()
    );
    store
        .connection
        .execute_unreplicated("DELETE FROM managed_secret_key", [])?;
    assert!(
        store
            .resolve_secret(&key, Scope::All, item.reference)
            .is_err()
    );
    assert!(
        store
            .put_secret(RequestId::new(), &key, "another", None, b"value")
            .is_err()
    );
    assert_eq!(store.get_secret("another")?, None);
    Ok(())
}

#[test]
fn test_rejected_names_and_oversize_values_leave_no_catalogue_or_key_binding() -> Result {
    let root = tempfile::tempdir()?;
    let key = key(root.path(), 7)?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    for name in [
        "",
        "../credential",
        "-credential",
        "credential/name",
        "credential\n",
        &"a".repeat(129),
    ] {
        assert!(
            store
                .put_secret(RequestId::new(), &key, name, None, b"value")
                .is_err()
        );
    }
    assert!(
        store
            .put_secret(
                RequestId::new(),
                &key,
                "credential",
                None,
                &vec![0; MAX_SECRET_BYTES + 1]
            )
            .is_err()
    );
    let count: i64 =
        store
            .connection
            .query_row("SELECT count(*) FROM managed_secret_key", [], |row| {
                row.get(0)
            })?;
    assert_eq!(count, 0);
    assert_eq!(store.get_secret("credential")?, None);
    Ok(())
}

#[test]
fn test_failed_database_write_rolls_back_key_binding_revision_and_receipt() -> Result {
    let root = tempfile::tempdir()?;
    let key = key(root.path(), 7)?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    // Failure after the key binding and catalogue INSERTs exercises atomic rollback.
    store.connection.execute_batch_unreplicated(
        "CREATE TRIGGER reject_secret_receipt BEFORE INSERT ON requests WHEN
        NEW.kind='managed_secret' BEGIN SELECT RAISE(ABORT,'injected receipt
        failure'); END;",
    )?;
    let request = RequestId::new();
    assert!(
        store
            .put_secret(request, &key, "credential", None, b"value")
            .is_err()
    );
    for table in [
        "managed_secret_key",
        "managed_secrets",
        "managed_secret_revisions",
        "requests",
    ] {
        let count: i64 =
            store
                .connection
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                    row.get(0)
                })?;
        assert_eq!(count, 0, "{table}");
    }
    store
        .connection
        .execute_batch_unreplicated("DROP TRIGGER reject_secret_receipt")?;
    let created = store.put_secret(request, &key, "credential", None, b"value")?;
    assert_eq!(created.reference.revision.get(), 1);
    Ok(())
}

#[test]
fn test_metadata_listing_is_sorted_keyless_and_has_only_current_revisions() -> Result {
    let root = tempfile::tempdir()?;
    let key = key(root.path(), 7)?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    store.check_secret_key(&key)?;
    assert!(store.list_secrets()?.is_empty());
    let last = store.put_secret(RequestId::new(), &key, "z-last", None, b"last-value")?;
    let first = store.put_secret(RequestId::new(), &key, "a-first", None, b"first-value")?;
    let updated = store.put_secret(
        RequestId::new(),
        &key,
        "z-last",
        Some(last.reference),
        b"updated-value",
    )?;
    drop(key);
    assert_eq!(store.list_secrets()?, vec![first, updated]);
    Ok(())
}

#[test]
fn test_launch_environment_keeps_pinned_values_after_update_and_does_not_change_records() -> Result
{
    let root = tempfile::tempdir()?;
    let state = root.path().join("state");
    fs::create_dir(&state)?;
    let key = key(root.path(), 7)?;
    let mut store = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
    let marker = b"PRIVATE-LAUNCH-SENTINEL-3559c623-268a-4502-873f-29b9a5df2bc4";
    let first = store.put_secret(RequestId::new(), &key, "credential", None, marker)?;
    let second = store.put_secret(
        RequestId::new(),
        &key,
        "credential",
        Some(first.reference),
        b"new-value",
    )?;
    let bindings = BTreeMap::from([("TOKEN".to_owned(), first.reference)]);
    let ordinary = BTreeMap::from([("LANG".to_owned(), "C".to_owned())]);
    let environment = store.resolve_secret_environment(
        Some(&key),
        ProjectId::DEFAULT,
        &bindings,
        &ordinary,
        &["/bin/true".to_owned()],
        &Default::default(),
    )?;
    assert_eq!(environment.expose()["TOKEN"].as_bytes(), marker);
    assert_eq!(environment.expose()["LANG"], "C");
    assert_eq!(ordinary.len(), 1);
    assert_eq!(store.get_secret("credential")?, Some(second));
    assert_eq!(format!("{environment:?}"), "LaunchEnvironment([redacted])");
    let receipts: i64 = store.connection.query_row(
        "SELECT count(*) FROM requests WHERE kind='managed_secret'",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(receipts, 2);
    for entry in fs::read_dir(&state)? {
        let bytes = fs::read(entry?.path())?;
        assert!(!bytes.windows(marker.len()).any(|window| window == marker));
    }
    Ok(())
}

#[test]
fn test_launch_environment_needs_a_key_only_when_secret_bindings_exist() -> Result {
    let root = tempfile::tempdir()?;
    let key = key(root.path(), 7)?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    let argv = vec!["/bin/true".to_owned()];
    let ordinary = BTreeMap::from([("LANG".to_owned(), "C".to_owned())]);
    assert_eq!(
        store
            .resolve_secret_environment(
                None,
                ProjectId::DEFAULT,
                &BTreeMap::new(),
                &ordinary,
                &argv,
                &Default::default()
            )?
            .expose(),
        &ordinary
    );
    let value = store.put_secret(RequestId::new(), &key, "credential", None, b"value")?;
    let bindings = BTreeMap::from([("TOKEN".to_owned(), value.reference)]);
    assert!(matches!(
        store.resolve_secret_environment(
            None,
            ProjectId::DEFAULT,
            &bindings,
            &ordinary,
            &argv,
            &Default::default()
        ),
        Err(StoreError::Busy(_))
    ));
    let wrong = self::key(root.path(), 8)?;
    assert!(
        store
            .resolve_secret_environment(
                Some(&wrong),
                ProjectId::DEFAULT,
                &bindings,
                &ordinary,
                &argv,
                &Default::default()
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn test_launch_environment_refuses_collisions_invalid_names_and_missing_revisions() -> Result {
    let root = tempfile::tempdir()?;
    let key = key(root.path(), 7)?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    let item = store.put_secret(RequestId::new(), &key, "credential", None, b"value")?;
    let argv = vec!["/bin/true".to_owned()];
    let ordinary = BTreeMap::from([("TOKEN".to_owned(), "ordinary-value".to_owned())]);
    let bindings = BTreeMap::from([("TOKEN".to_owned(), item.reference)]);
    assert!(
        store
            .resolve_secret_environment(
                Some(&key),
                ProjectId::DEFAULT,
                &bindings,
                &ordinary,
                &argv,
                &Default::default()
            )
            .is_err()
    );
    assert_eq!(ordinary["TOKEN"], "ordinary-value");
    for name in ["", "A=B", "A\0B", &"x".repeat(129)] {
        let bindings = BTreeMap::from([(name.to_owned(), item.reference)]);
        assert!(
            store
                .resolve_secret_environment(
                    Some(&key),
                    ProjectId::DEFAULT,
                    &bindings,
                    &BTreeMap::new(),
                    &argv,
                    &Default::default()
                )
                .is_err()
        );
    }
    let unavailable = SecretReference {
        id: Uuid::new_v4(),
        revision: NonZeroU64::MIN,
    };
    let bindings = BTreeMap::from([
        ("A_VALID".to_owned(), item.reference),
        ("Z_MISSING".to_owned(), unavailable),
    ]);
    assert!(
        store
            .resolve_secret_environment(
                Some(&key),
                ProjectId::DEFAULT,
                &bindings,
                &BTreeMap::new(),
                &argv,
                &Default::default()
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn test_launch_environment_refuses_binary_nul_and_oversize_values_without_echoing_them() -> Result {
    let root = tempfile::tempdir()?;
    let key = key(root.path(), 7)?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    let argv = vec!["/bin/true".to_owned()];
    for (name, value) in [
        ("binary", vec![0xff; 32]),
        ("nul", b"private\0value".to_vec()),
        ("large", vec![b'x'; 4097]),
    ] {
        let item = store.put_secret(RequestId::new(), &key, name, None, &value)?;
        let bindings = BTreeMap::from([("TOKEN".to_owned(), item.reference)]);
        let error = store
            .resolve_secret_environment(
                Some(&key),
                ProjectId::DEFAULT,
                &bindings,
                &BTreeMap::new(),
                &argv,
                &Default::default(),
            )
            .err()
            .ok_or_else(|| std::io::Error::other("expected environment input rejection"))?;
        assert!(
            !error
                .to_string()
                .as_bytes()
                .windows(value.len())
                .any(|window| window == value)
        );
    }
    Ok(())
}

#[test]
fn test_combined_launch_environment_and_json_expansion_obey_guest_frame_limits() -> Result {
    let root = tempfile::tempdir()?;
    let key = key(root.path(), 7)?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    let argv = vec!["/bin/true".to_owned()];
    let item = store.put_secret(
        RequestId::new(),
        &key,
        "credential",
        None,
        &vec![b'\x01'; 4096],
    )?;
    let ordinary: BTreeMap<_, _> = (0..127).map(|i| (format!("N{i}"), String::new())).collect();
    let bindings = BTreeMap::from([("TOKEN".to_owned(), item.reference)]);
    assert_eq!(
        store
            .resolve_secret_environment(
                Some(&key),
                ProjectId::DEFAULT,
                &bindings,
                &ordinary,
                &argv,
                &Default::default()
            )?
            .expose()
            .len(),
        128
    );
    let mut too_many = ordinary.clone();
    too_many.insert("ONE_MORE".to_owned(), String::new());
    assert!(
        store
            .resolve_secret_environment(
                Some(&key),
                ProjectId::DEFAULT,
                &bindings,
                &too_many,
                &argv,
                &Default::default()
            )
            .is_err()
    );
    let expanded = BTreeMap::from([
        ("A".to_owned(), item.reference),
        ("B".to_owned(), item.reference),
        ("C".to_owned(), item.reference),
    ]);
    let error = store
        .resolve_secret_environment(
            Some(&key),
            ProjectId::DEFAULT,
            &expanded,
            &BTreeMap::new(),
            &argv,
            &Default::default(),
        )
        .err()
        .ok_or_else(|| std::io::Error::other("expected guest frame limit"))?;
    assert!(error.to_string().contains("guest frame limit"));
    Ok(())
}

#[test]
fn test_launch_environment_rejects_invalid_complete_command_and_process_settings() -> Result {
    let store = testing::store()?;
    for argv in [vec![], vec![String::new()], vec!["bad\0command".to_owned()]] {
        assert!(
            store
                .resolve_secret_environment(
                    None,
                    ProjectId::DEFAULT,
                    &BTreeMap::new(),
                    &BTreeMap::new(),
                    &argv,
                    &Default::default()
                )
                .is_err()
        );
    }
    let settings = ProcessSettings {
        working_directory: "relative".into(),
        ..Default::default()
    };
    assert!(
        store
            .resolve_secret_environment(
                None,
                ProjectId::DEFAULT,
                &BTreeMap::new(),
                &BTreeMap::new(),
                &["/bin/true".to_owned()],
                &settings
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn test_removal_names_the_instances_that_bind_a_secret_until_they_are_removed() -> Result {
    let root = tempfile::tempdir()?;
    let key = key(root.path(), 7)?;
    let mut store = testing::store()?;
    let stored = store.put_secret(RequestId::new(), &key, "database", None, b"value")?;
    let mut spec = testing::small_spec("web");
    spec.secret_environment
        .insert("TOKEN".to_owned(), stored.reference);
    store.create_instance(NewInstance::new(RequestId::new(), spec))?;
    let refused = store
        .remove_secret("database")
        .err()
        .ok_or("removed a bound secret")?;
    assert!(refused.to_string().contains("instances web"), "{refused}");
    let tx = store.connection.write()?;
    tx.execute("UPDATE instances SET state = 'removed'", [])?;
    tx.commit()?;
    assert_eq!(store.remove_secret("database")?, stored);
    Ok(())
}

// One record of each kind that names a secret in its record, as the store
// writes them, and how to retire it.
const RECORDS: [(&str, &[&str], &str); 6] = [
    (
        "pending runs",
        &["INSERT INTO run_intents (request, project, name, record)
        VALUES ('r', ?1, 'queued', json_object('state', json_object('kind', 'pending'), 'secret', ?2))"],
        "UPDATE run_intents SET record = json_set(record, '$.state.kind', 'started')",
    ),
    (
        "workloads",
        &[
            "INSERT INTO workloads (id, project, name, state, revision, record)
            VALUES ('w', ?1, 'api', 'running', 'v2', '{}')",
            "INSERT INTO workload_revisions (id, workload, number, record) VALUES ('v1', 'w', 1, ?2)",
            "INSERT INTO workload_revisions (id, workload, number, record) VALUES ('v2', 'w', 2, '{}')",
        ],
        "UPDATE workloads SET state = 'removed'",
    ),
    (
        "pools",
        &["INSERT INTO sandbox_pools (id, project, name, template, record)
        VALUES ('p', ?1, 'warm', 't', ?2)"],
        "UPDATE sandbox_pools SET name = NULL",
    ),
    (
        "durable classes",
        &["INSERT INTO durable_classes (id, project, name, template, state, record)
        VALUES ('d', ?1, 'session', 't', 'active', ?2)"],
        "UPDATE durable_classes SET state = 'removed'",
    ),
    (
        "scripts",
        &[
            "INSERT INTO scripts (id, project, name, state, record)
            VALUES ('s', ?1, 'hello', 'active', '{}')",
            "INSERT INTO script_versions (script, id, number, state, record, modules)
            VALUES ('s', 'v', 1, 'ready', ?2, '{}')",
        ],
        "UPDATE scripts SET state = 'removed'",
    ),
    (
        "egress policies",
        &[
            "INSERT INTO egress_catalog (id, project, name, revision) VALUES ('e', ?1, 'broker', 2)",
            "INSERT INTO egress_revisions (id, revision, record) VALUES ('e', 1, '{}')",
            "INSERT INTO egress_revisions (id, revision, record) VALUES ('e', 2, ?2)",
        ],
        "UPDATE egress_catalog SET name = NULL",
    ),
];

#[test]
fn test_removal_names_every_kind_of_record_that_still_uses_a_secret() -> Result {
    let root = tempfile::tempdir()?;
    let key = key(root.path(), 7)?;
    for (kind, inserts, retire) in RECORDS {
        let mut store = testing::store()?;
        let stored = store.put_secret(RequestId::new(), &key, "database", None, b"value")?;
        let record = serde_json::json!({ "secret": stored.reference }).to_string();
        let values: [&dyn ToSql; 2] = [&ProjectId::DEFAULT, &record];
        let tx = store.connection.write()?;
        for insert in inserts {
            let mut statement = tx.prepare(insert)?;
            for index in 1..=statement.parameter_count() {
                statement.raw_bind_parameter(index, values[index - 1])?;
            }
            statement.raw_execute()?;
        }
        tx.commit()?;
        let refused = store.remove_secret("database").err().ok_or(kind)?;
        assert!(refused.to_string().contains(kind), "{kind}: {refused}");
        let tx = store.connection.write()?;
        tx.execute(retire, [])?;
        tx.commit()?;
        assert_eq!(store.remove_secret("database")?, stored, "{kind}");
    }
    Ok(())
}
