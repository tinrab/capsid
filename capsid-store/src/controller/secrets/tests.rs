use std::fs;

use capsid_authority::Authority;
use capsid_core::{Category, testing::Result};
use capsid_host::{StateRoot, secret::MAX_SECRET_BYTES};
use capsid_model::{ProjectId, time::UnixMillis};
use rusqlite::ToSql;

use crate::{
    controller::secrets::*,
    scope::Scope,
    testing::{self, keyring, new_instance, project},
};

fn wrong() -> Result<Keyring> {
    Ok(Keyring::unsealed(SealingKey::random()?))
}

fn current(store: &ControllerStore, name: &str) -> Result<Option<SecretMetadata>> {
    Ok(get(&store.connection, store.project(), name)?)
}

#[test]
fn test_replay_after_update_reopen_and_projection_loss_preserves_original_revisions() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let key = keyring(&mut store)?;
    let create = RequestId::new();
    let first = store.put_secret(
        create,
        &key,
        "database",
        None,
        b"first-credential",
        UnixMillis::now(),
    )?;
    let update = RequestId::new();
    let second = store.put_secret(
        update,
        &key,
        "database",
        Some(first.reference),
        b"second-credential",
        UnixMillis::now(),
    )?;
    assert_eq!(second.reference.id, first.reference.id);
    assert_eq!(second.reference.revision.get(), 2);
    assert_eq!(
        store.put_secret(
            create,
            &key,
            "database",
            None,
            b"first-credential",
            UnixMillis::now()
        )?,
        first
    );
    assert_eq!(current(&store, "database")?, Some(second.clone()));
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
    assert_eq!(current(&store, "database")?, Some(second.clone()));
    assert_eq!(
        store.put_secret(
            create,
            &key,
            "database",
            None,
            b"first-credential",
            UnixMillis::now()
        )?,
        first
    );
    assert_eq!(
        store.put_secret(
            update,
            &key,
            "database",
            Some(first.reference),
            b"second-credential",
            UnixMillis::now()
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
    let mut store = ControllerStore::open(&Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
    let key = keyring(&mut store)?;
    let request = RequestId::new();
    let first = store.put_secret(
        request,
        &key,
        "credential",
        None,
        b"original-value",
        UnixMillis::now(),
    )?;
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
            store.put_secret(request, &key, name, expected, value, UnixMillis::now()),
            Err(ref error) if error.category() == Category::Conflict
        ));
    }
    assert!(
        store
            .put_secret(
                RequestId::new(),
                &key,
                "credential",
                None,
                b"unconditional-update",
                UnixMillis::now()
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
                b"new-value",
                UnixMillis::now()
            )
            .is_err()
    );
    let second = store.put_secret(
        RequestId::new(),
        &key,
        "credential",
        Some(first.reference),
        b"updated-value",
        UnixMillis::now(),
    )?;
    assert!(
        store
            .put_secret(
                RequestId::new(),
                &key,
                "credential",
                Some(first.reference),
                b"stale-update",
                UnixMillis::now()
            )
            .is_err()
    );
    assert_eq!(current(&store, "credential")?, Some(second));
    assert_eq!(current(&store, "other-name")?, None);
    let count: i64 =
        store
            .connection
            .query_row("SELECT COUNT(*) FROM managed_secret_revisions", [], |row| {
                row.get(0)
            })?;
    assert_eq!(count, 2);
    Ok(())
}

#[test]
fn test_wrong_key_cannot_create_a_new_name_update_replay_or_resolve() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
    let correct = keyring(&mut store)?;
    let wrong = wrong()?;
    let request = RequestId::new();
    let first = store.put_secret(
        request,
        &correct,
        "credential",
        None,
        b"value",
        UnixMillis::now(),
    )?;
    assert!(
        store
            .put_secret(
                RequestId::new(),
                &wrong,
                "another",
                None,
                b"value",
                UnixMillis::now()
            )
            .is_err()
    );
    assert!(
        store
            .put_secret(
                RequestId::new(),
                &wrong,
                "credential",
                Some(first.reference),
                b"new-value",
                UnixMillis::now()
            )
            .is_err()
    );
    assert!(
        store
            .put_secret(
                request,
                &wrong,
                "credential",
                None,
                b"value",
                UnixMillis::now()
            )
            .is_err()
    );
    assert!(
        store
            .resolve_secret(&wrong, Scope::All, first.reference)
            .is_err()
    );
    assert_eq!(current(&store, "another")?, None);
    assert_eq!(current(&store, "credential")?, Some(first));
    Ok(())
}

#[test]
fn test_accepted_history_and_sqlite_files_never_contain_plaintext_or_root_key() -> Result {
    let root = tempfile::tempdir()?;
    let database = StateRoot::new(root.path().join("state"));
    fs::create_dir(&database)?;
    let mut store = ControllerStore::open(&Authority::isolated(&database.controller_db())?)?;
    let key = keyring(&mut store)?;
    let root_key = key.root()?.expose().to_vec();
    let marker = b"CAPSID-PRIVATE-SENTINEL-670f367d-6c6e-45b3-8319-27401403d2f8";
    let item = store.put_secret(
        RequestId::new(),
        &key,
        "credential",
        None,
        marker,
        UnixMillis::now(),
    )?;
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
            !bytes.windows(32).any(|window| window == root_key),
            "root key in {:?}",
            entry.file_name()
        );
    }
    Ok(())
}

#[test]
fn test_tampered_ciphertext_and_missing_keyring_fail_closed() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
    let key = keyring(&mut store)?;
    let item = store.put_secret(
        RequestId::new(),
        &key,
        "credential",
        None,
        b"value",
        UnixMillis::now(),
    )?;
    store.connection.execute_unreplicated(
        "UPDATE managed_secret_revisions SET envelope = zeroblob(41)",
        [],
    )?;
    assert!(
        store
            .resolve_secret(&key, Scope::All, item.reference)
            .is_err()
    );
    store.connection.execute_batch_unreplicated(
        "DELETE FROM project_keys; DELETE FROM keyring_seals; DELETE FROM keyring_terms;",
    )?;
    assert!(
        store
            .resolve_secret(&key, Scope::All, item.reference)
            .is_err()
    );
    assert!(
        store
            .put_secret(
                RequestId::new(),
                &key,
                "another",
                None,
                b"value",
                UnixMillis::now()
            )
            .is_err()
    );
    assert_eq!(current(&store, "another")?, None);
    Ok(())
}

#[test]
fn test_rejected_names_and_oversize_values_leave_no_catalogue_or_project_key() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
    let key = keyring(&mut store)?;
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
                .put_secret(
                    RequestId::new(),
                    &key,
                    name,
                    None,
                    b"value",
                    UnixMillis::now()
                )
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
                &vec![0; MAX_SECRET_BYTES + 1],
                UnixMillis::now()
            )
            .is_err()
    );
    let count: i64 =
        store
            .connection
            .query_row("SELECT COUNT(*) FROM project_keys", [], |row| row.get(0))?;
    assert_eq!(count, 0);
    assert_eq!(current(&store, "credential")?, None);
    Ok(())
}

#[test]
fn test_failed_database_write_rolls_back_project_key_revision_and_receipt() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
    let key = keyring(&mut store)?;
    // Failure after the project key and catalogue INSERTs exercises atomic rollback.
    store.connection.execute_batch_unreplicated(
        "CREATE TRIGGER reject_secret_receipt BEFORE INSERT ON requests WHEN
        NEW.kind='managed_secret' BEGIN SELECT RAISE(ABORT,'injected receipt
        failure'); END;",
    )?;
    let request = RequestId::new();
    assert!(
        store
            .put_secret(
                request,
                &key,
                "credential",
                None,
                b"value",
                UnixMillis::now()
            )
            .is_err()
    );
    for table in [
        "project_keys",
        "managed_secrets",
        "managed_secret_revisions",
        "requests",
    ] {
        let count: i64 =
            store
                .connection
                .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                    row.get(0)
                })?;
        assert_eq!(count, 0, "{table}");
    }
    store
        .connection
        .execute_batch_unreplicated("DROP TRIGGER reject_secret_receipt")?;
    let created = store.put_secret(
        request,
        &key,
        "credential",
        None,
        b"value",
        UnixMillis::now(),
    )?;
    assert_eq!(created.reference.revision.get(), 1);
    Ok(())
}

#[test]
fn test_metadata_listing_is_sorted_keyless_and_has_only_current_revisions() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
    let key = keyring(&mut store)?;
    assert_eq!(store.list_secrets()?, []);
    let last = store.put_secret(
        RequestId::new(),
        &key,
        "z-last",
        None,
        b"last-value",
        UnixMillis::now(),
    )?;
    let first = store.put_secret(
        RequestId::new(),
        &key,
        "a-first",
        None,
        b"first-value",
        UnixMillis::now(),
    )?;
    let updated = store.put_secret(
        RequestId::new(),
        &key,
        "z-last",
        Some(last.reference),
        b"updated-value",
        UnixMillis::now(),
    )?;
    drop(key);
    assert_eq!(store.list_secrets()?, vec![first, updated]);
    Ok(())
}

fn binding(text: &str) -> Result<SecretBinding> {
    Ok(text.parse()?)
}

fn bound_instance(
    store: &mut ControllerStore,
    name: &str,
    environment: &[(&str, &str)],
    files: &[(&str, &str)],
) -> Result<Instance> {
    let mut spec = testing::small_spec(name);
    for (name, text) in environment {
        spec.secrets
            .environment
            .insert((*name).to_owned(), binding(text)?);
    }
    for (name, text) in files {
        spec.secrets
            .files
            .insert((*name).to_owned(), binding(text)?);
    }
    Ok(store
        .create_instance(new_instance(RequestId::new(), spec))?
        .instance)
}

#[test]
fn test_delivery_follows_the_newest_revision_or_keeps_a_pinned_one() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path().join("state"));
    fs::create_dir(&state)?;
    let mut store = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
    let key = keyring(&mut store)?;
    let marker = b"PRIVATE-LAUNCH-SENTINEL-3559c623-268a-4502-873f-29b9a5df2bc4";
    let first = store.put_secret(
        RequestId::new(),
        &key,
        "credential",
        None,
        marker,
        UnixMillis::now(),
    )?;
    let instance = bound_instance(
        &mut store,
        "web",
        &[("TOKEN", "credential"), ("PINNED", "credential@1")],
        &[("tls.pem", "credential")],
    )?;
    store.put_secret(
        RequestId::new(),
        &key,
        "credential",
        Some(first.reference),
        b"new-value",
        UnixMillis::now(),
    )?;
    let delivered = store.deliver_secrets(&key, &instance, &SecretsRequest::default())?;
    assert_eq!(delivered.values.len(), 2);
    assert_eq!(delivered.values["credential"].value, b"new-value");
    assert_eq!(delivered.values["credential"].held.revision.get(), 2);
    assert_eq!(delivered.values["credential@1"].value, marker);

    // What the attempt already has is not sent again.
    let known = SecretsRequest {
        known: delivered
            .values
            .iter()
            .map(|(selector, value)| (selector.clone(), value.held))
            .collect(),
        wait_ms: 0,
    };
    assert!(
        store
            .deliver_secrets(&key, &instance, &known)?
            .values
            .is_empty()
    );
    for entry in fs::read_dir(&state)? {
        let bytes = fs::read(entry?.path())?;
        assert!(!bytes.windows(marker.len()).any(|window| window == marker));
    }
    Ok(())
}

#[test]
fn test_a_secret_keeps_its_newest_revisions_and_those_a_binding_pins() -> Result {
    let mut store = testing::store()?;
    let key = keyring(&mut store)?;
    let mut references = Vec::new();
    for _ in 0..MAX_REVISIONS + 2 {
        let stored = store.put_secret(
            RequestId::new(),
            &key,
            "credential",
            references.last().copied(),
            b"value",
            UnixMillis::now(),
        )?;
        references.push(stored.reference);
        if references.len() == 2 {
            bound_instance(&mut store, "web", &[("PINNED", "credential@2")], &[])?;
        }
    }
    assert!(
        store
            .resolve_secret(&key, Scope::All, references[0])
            .is_err()
    );
    for reference in &references[1..] {
        store.resolve_secret(&key, Scope::All, *reference)?;
    }
    assert!(
        store
            .check_secret_bindings([&binding("credential@1")?])
            .is_err()
    );
    store.check_secret_bindings([&binding("credential@2")?])?;
    Ok(())
}

#[test]
fn test_delivery_needs_a_key_only_when_a_value_is_sent() -> Result {
    let mut store = testing::store()?;
    let key = keyring(&mut store)?;
    store.put_secret(
        RequestId::new(),
        &key,
        "credential",
        None,
        b"value",
        UnixMillis::now(),
    )?;
    let unbound = bound_instance(&mut store, "unbound", &[], &[])?;
    assert!(
        store
            .deliver_secrets(&Keyring::default(), &unbound, &SecretsRequest::default())?
            .values
            .is_empty()
    );
    let bound = bound_instance(&mut store, "bound", &[("TOKEN", "credential")], &[])?;
    let sealed = store
        .deliver_secrets(&Keyring::default(), &bound, &SecretsRequest::default())
        .err()
        .ok_or("delivered without a key")?;
    assert_eq!(sealed.category(), Category::Busy);
    Ok(())
}

#[test]
fn test_bindings_must_name_a_secret_and_a_revision_it_has() -> Result {
    let mut store = testing::store()?;
    let key = keyring(&mut store)?;
    store.put_secret(
        RequestId::new(),
        &key,
        "credential",
        None,
        b"value",
        UnixMillis::now(),
    )?;
    store.check_secret_bindings([&binding("credential")?, &binding("credential@1")?])?;
    for missing in ["absent", "credential@2"] {
        assert!(
            store.check_secret_bindings([&binding(missing)?]).is_err(),
            "{missing}"
        );
    }
    Ok(())
}

#[test]
fn test_environment_values_must_be_text_but_files_take_any_bytes() -> Result {
    let mut store = testing::store()?;
    let key = keyring(&mut store)?;
    let marker = b"\xffPRIVATE-BINARY-SENTINEL";
    store.put_secret(
        RequestId::new(),
        &key,
        "binary",
        None,
        marker,
        UnixMillis::now(),
    )?;
    let file = bound_instance(&mut store, "file", &[], &[("blob", "binary")])?;
    assert_eq!(
        store
            .deliver_secrets(&key, &file, &SecretsRequest::default())?
            .values["binary"]
            .value,
        marker
    );
    let environment = bound_instance(&mut store, "environment", &[("BLOB", "binary")], &[])?;
    let refused = store
        .deliver_secrets(&key, &environment, &SecretsRequest::default())
        .err()
        .ok_or("delivered binary environment")?;
    assert!(refused.to_string().contains("secret binary"), "{refused}");
    assert!(!refused.to_string().contains("SENTINEL"), "{refused}");
    Ok(())
}

#[test]
fn test_removal_names_the_instances_that_bind_a_secret_until_they_are_removed() -> Result {
    let mut store = testing::store()?;
    let key = keyring(&mut store)?;
    let stored = store.put_secret(
        RequestId::new(),
        &key,
        "database",
        None,
        b"value",
        UnixMillis::now(),
    )?;
    // An instance named like the secret does not bind it.
    let mut unrelated = testing::small_spec("database");
    unrelated
        .environment
        .insert("NAME".to_owned(), "database".to_owned());
    store.create_instance(new_instance(RequestId::new(), unrelated))?;
    let mut spec = testing::small_spec("web");
    spec.secrets
        .files
        .insert("db.conf".to_owned(), binding("database@1:SIGHUP")?);
    store.create_instance(new_instance(RequestId::new(), spec))?;
    let refused = store
        .remove_secret("database")
        .err()
        .ok_or("removed a bound secret")?;
    assert!(
        refused.to_string().contains("used by instances web;"),
        "{refused}"
    );
    let tx = store.connection.write()?;
    tx.execute("UPDATE instances SET state = 'removed'", [])?;
    tx.commit()?;
    assert_eq!(store.remove_secret("database")?, stored);
    Ok(())
}

// One record of each kind that binds a secret, and how to retire it.
const RECORDS: [(&str, &[&str], &str); 7] = [
    (
        "registry logins",
        &[
            "INSERT INTO registry_logins (project, registry, username, secret)
            VALUES (?1, 'registry.example', 'operator', 'database')",
        ],
        "DELETE FROM registry_logins",
    ),
    (
        "pending runs",
        &["INSERT INTO run_intents (request, project, name, record)
        VALUES ('r', ?1, 'queued', json_object('state', json_object('kind', 'pending'), 'run', json(?2)))"],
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
        &["INSERT INTO sandbox_pools (id, project, name, record)
        VALUES ('p', ?1, 'warm', ?2)"],
        "UPDATE sandbox_pools SET name = NULL",
    ),
    (
        "durable classes",
        &["INSERT INTO durable_classes (id, project, name, state, record)
        VALUES ('d', ?1, 'session', 'active', ?2)"],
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
    for (kind, inserts, retire) in RECORDS {
        let mut store = testing::store()?;
        let key = keyring(&mut store)?;
        let stored = store.put_secret(
            RequestId::new(),
            &key,
            "database",
            None,
            b"value",
            UnixMillis::now(),
        )?;
        // Egress brokers name a secret by ID; the rest bind it by name.
        let record = if kind == "egress policies" {
            serde_json::json!({ "definition": { "spec": { "secret": stored.reference } } })
        } else {
            serde_json::json!({ "spec": { "secrets": { "environment": { "TOKEN": "database" } } } })
        }
        .to_string();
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

#[test]
fn test_a_restored_controller_opens_its_secrets_with_the_same_root() -> Result {
    use capsid_authority::{
        ReplicatedConnection, Successor, read_header, restore_snapshot, snapshot_id, write_snapshot,
    };
    use capsid_model::{ClusterId, NodeId, snapshot::SnapshotHeader, versions};

    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let authority = Authority::isolated(&path)?;
    let mut store = ControllerStore::open(&authority)?;
    let key = keyring(&mut store)?;
    let secret = store.put_secret(
        RequestId::new(),
        &key,
        "database",
        None,
        b"kept-credential",
        UnixMillis::now(),
    )?;
    let mut registry = ReplicatedConnection::open_registry(&authority)?;
    let tx = registry.write()?;
    tx.execute(
        "INSERT INTO controller_epoch (id, generation) VALUES (1, 1)",
        [],
    )?;
    tx.commit()?;
    let mut backup = authority.backup()?;
    let node = NodeId::new();
    let header = SnapshotHeader {
        format: 0,
        id: snapshot_id(),
        cluster: ClusterId::new(),
        authority: backup.epoch,
        controller: node,
        member: backup.member,
        index: backup.index,
        schema: versions::STORE_SCHEMA,
        created_at: UnixMillis::now(),
        data_key: Vec::new(),
        root_seal: Vec::new(),
    };
    let mut file = Vec::new();
    write_snapshot(&mut file, header, &key.root()?, b"{}", &mut backup.file)?;
    drop((store, registry));
    drop(authority);
    assert_eq!(read_header(&mut file.as_slice())?.index, backup.index);

    let target = tempfile::tempdir()?;
    let restored = StateRoot::new(target.path()).controller_db();
    restore_snapshot(
        &mut file.as_slice(),
        &restored,
        &key.root()?,
        &Successor {
            node,
            endpoint: None,
            revoke: Vec::new(),
            now: UnixMillis::now(),
        },
    )?;
    let store = ControllerStore::open(&Authority::isolated(&restored)?)?;
    store.verify_root(&key.root()?)?;
    assert_eq!(
        store
            .resolve_secret(&key, Scope::All, secret.reference)?
            .expose(),
        b"kept-credential"
    );
    Ok(())
}

#[test]
fn test_a_shared_secret_reaches_the_projects_below_that_have_none_of_their_own() -> Result {
    let mut store = testing::store()?;
    let key = keyring(&mut store)?;
    let team = project(&mut store, "team")?;
    let app = project(&mut store, "team/app")?;
    let own = project(&mut store, "team/own")?;
    store.set_scope(Scope::Project(team));
    let shared = store.put_secret(
        RequestId::new(),
        &key,
        "api-key",
        None,
        b"team-value",
        UnixMillis::now(),
    )?;
    store.set_scope(Scope::Project(app));
    let early = bound_instance(&mut store, "early", &[("KEY", "api-key")], &[])?;
    assert!(
        store
            .deliver_secrets(&key, &early, &SecretsRequest::default())
            .is_err()
    );

    store.set_scope(Scope::Project(team));
    store.share_secret("api-key", true, UnixMillis::now())?;
    store.set_scope(Scope::Project(own));
    store.put_secret(
        RequestId::new(),
        &key,
        "api-key",
        None,
        b"own-value",
        UnixMillis::now(),
    )?;
    let mine = bound_instance(&mut store, "mine", &[("KEY", "api-key")], &[])?;
    let delivered = store.deliver_secrets(&key, &mine, &SecretsRequest::default())?;
    assert_eq!(delivered.values["api-key"].value, b"own-value");

    store.set_scope(Scope::Project(app));
    let heir = bound_instance(&mut store, "heir", &[("KEY", "api-key")], &[])?;
    let delivered = store.deliver_secrets(&key, &heir, &SecretsRequest::default())?;
    assert_eq!(delivered.values["api-key"].value, b"team-value");

    // The team can't remove or unshare it while a binding below takes it.
    store.set_scope(Scope::Project(team));
    let users = store.inspect_secret("api-key")?.users;
    assert!(
        users
            .iter()
            .any(|used| used.names.iter().any(|name| name == "team/app/heir")),
        "{users:?}"
    );
    assert!(store.inspect_secret("api-key")?.metadata.shared);
    assert_eq!(
        store
            .share_secret("api-key", false, UnixMillis::now())
            .err()
            .map(|error| error.category()),
        Some(Category::Conflict)
    );
    assert!(store.remove_secret("api-key").is_err());
    let next = store.put_secret(
        RequestId::new(),
        &key,
        "api-key",
        Some(shared.reference),
        b"rotated",
        UnixMillis::now(),
    )?;
    assert!(next.shared);
    let delivered = store.deliver_secrets(&key, &heir, &SecretsRequest::default())?;
    assert_eq!(delivered.values["api-key"].value, b"rotated");
    Ok(())
}

#[test]
fn test_a_binding_below_follows_the_nearest_secret_at_the_same_revision() -> Result {
    let mut store = testing::store()?;
    let key = keyring(&mut store)?;
    let top = project(&mut store, "top")?;
    let team = project(&mut store, "top/team")?;
    let app = project(&mut store, "top/team/app")?;
    let put = |store: &mut ControllerStore, project, value: &[u8]| {
        store.set_scope(Scope::Project(project));
        store.put_secret(
            RequestId::new(),
            &key,
            "api-key",
            None,
            value,
            UnixMillis::now(),
        )
    };
    put(&mut store, top, b"top-value")?;
    store.share_secret("api-key", true, UnixMillis::now())?;
    store.set_scope(Scope::Project(app));
    let instance = bound_instance(&mut store, "heir", &[], &[("key", "api-key")])?;
    let delivered = store.deliver_secrets(&key, &instance, &SecretsRequest::default())?;
    assert_eq!(delivered.values["api-key"].value, b"top-value");
    let known = SecretsRequest {
        known: [("api-key".to_owned(), delivered.values["api-key"].held)].into(),
        wait_ms: 0,
    };

    // Each secret is at revision 1, so only its identity tells it apart.
    put(&mut store, team, b"team-value")?;
    let unchanged = store.deliver_secrets(&key, &instance, &known)?;
    assert!(unchanged.values.is_empty());
    let secrets = store.commits().secrets();
    let before = *secrets.borrow();
    store.share_secret("api-key", true, UnixMillis::now())?;
    assert!(*secrets.borrow() > before);
    let delivered = store.deliver_secrets(&key, &instance, &known)?;
    assert_eq!(delivered.values["api-key"].value, b"team-value");

    put(&mut store, app, b"own-value")?;
    let delivered = store.deliver_secrets(&key, &instance, &known)?;
    assert_eq!(delivered.values["api-key"].value, b"own-value");
    Ok(())
}
