use capsid_core::{Category, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{AuthorityEpoch, ClusterId, NodeId, time::UnixMillis};

use super::*;
use crate::ReplicatedConnection;

const IDENTITY: &[u8] = br#"{"cluster":"fixture"}"#;

struct Saved {
    bytes: Vec<u8>,

    root: SealingKey,

    epoch: AuthorityEpoch,

    controller: NodeId,

    worker: NodeId,
}

fn successor(node: NodeId, now: UnixMillis) -> Successor {
    Successor {
        node,
        endpoint: None,
        revoke: Vec::new(),
        now,
    }
}

fn save(schema: u32) -> Result<Saved> {
    let (node, other) = (NodeId::new(), NodeId::new());
    let root_dir = tempfile::tempdir()?;
    let path = StateRoot::new(root_dir.path()).controller_db();
    let authority = Authority::isolated(&path)?;
    let mut controller = ReplicatedConnection::open_controller(&authority)?;
    let mut registry = ReplicatedConnection::open_registry(&authority)?;
    let tx = controller.write()?;
    tx.execute(
        "INSERT INTO execution_channels VALUES ('node-a', '{\"accepted\":null,\"pending\":null}')",
        [],
    )?;
    tx.commit()?;
    let tx = registry.write()?;
    tx.execute(
        "INSERT INTO controller_epoch (id, generation) VALUES (1, 7)",
        [],
    )?;
    tx.execute(
        "INSERT INTO controllers (member, node, address, api)
         VALUES (1, ?1, '10.0.0.1:7000', '10.0.0.1:7001'),
                (2, ?2, '10.0.0.2:7000', NULL)",
        [node, NodeId::new()],
    )?;
    tx.execute(
        "INSERT INTO nodes (id, role) VALUES (?1, 'controller')",
        [node],
    )?;
    tx.execute(
        "INSERT INTO nodes (id, role) VALUES (?1, 'worker')",
        [other],
    )?;
    tx.execute(
        "INSERT INTO enrollment_tokens (sha256, role, expires_at, marks) VALUES ('t', 'worker', 9, '{}')",
        [],
    )?;
    tx.commit()?;
    let mut backup = authority.backup()?;
    let root = SealingKey::random()?;
    let header = SnapshotHeader {
        format: 0,
        id: snapshot_id(),
        cluster: ClusterId::new(),
        authority: backup.epoch,
        controller: node,
        member: backup.member,
        index: backup.index,
        schema,
        created_at: UnixMillis::now(),
        data_key: Vec::new(),
        root_seal: Vec::new(),
    };
    let mut bytes = Vec::new();
    write_snapshot(&mut bytes, header, &root, IDENTITY, &mut backup.file)?;
    Ok(Saved {
        bytes,
        root,
        epoch: backup.epoch,
        controller: node,
        worker: other,
    })
}

#[test]
fn test_a_restored_controller_is_the_only_voter_in_a_new_era() -> Result {
    let saved = save(versions::STORE_SCHEMA)?;
    let header = read_header(&mut saved.bytes.as_slice())?;
    assert_eq!(header.authority, saved.epoch);

    let target = tempfile::tempdir()?;
    let path = StateRoot::new(target.path()).controller_db();
    let now = UnixMillis::now();
    let restored = restore_snapshot(
        &mut saved.bytes.as_slice(),
        &path,
        &saved.root,
        &successor(saved.worker, now),
    )?;
    assert_eq!(restored.identity, IDENTITY);
    assert_eq!(
        restored.succession.endpoint,
        Some("10.0.0.1:7000".parse()?),
        "the workers find it where the old controller was"
    );

    let authority = Authority::isolated(&path)?;
    assert!(authority.leadership().is_leader());
    assert_eq!(authority.0.epoch, saved.epoch);
    let controller = ReplicatedConnection::open_controller(&authority)?;
    let adopts: bool = controller.query_row(
        "SELECT json_extract(record, '$.adopt') FROM execution_channels WHERE node = 'node-a'",
        [],
        |row| row.get(0),
    )?;
    assert!(adopts);
    let registry = ReplicatedConnection::open_registry(&authority)?;
    let (generation, restored_at): (u64, UnixMillis) = registry.query_row(
        "SELECT generation, restored_at FROM controller_epoch",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    assert_eq!(generation >> 32, authority.era());
    assert!(authority.era() > 1, "an era is a time");
    assert_eq!(restored_at, now);
    let members: Vec<(NodeId, Option<String>)> = registry
        .prepare("SELECT node, api FROM controllers")?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    assert_eq!(members, [(saved.worker, Some("10.0.0.1:7001".to_owned()))]);
    let live: Vec<NodeId> = registry
        .prepare("SELECT id FROM nodes WHERE role = 'controller' AND revoked_at IS NULL")?
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    assert_eq!(live, [saved.worker]);
    let tokens: u64 = registry.query_row("SELECT COUNT(*) FROM enrollment_tokens", [], |row| {
        row.get(0)
    })?;
    assert_eq!(tokens, 0);

    // The restored controller leads alone and keeps replicating.
    drop(controller);
    let mut controller = ReplicatedConnection::open_controller(&authority)?;
    let tx = controller.write()?;
    tx.execute("DELETE FROM execution_channels", [])?;
    tx.commit()?;

    // A restore writes only into an empty place.
    let again = restore_snapshot(
        &mut saved.bytes.as_slice(),
        &path,
        &saved.root,
        &successor(saved.worker, now),
    );
    assert!(again.is_err());
    Ok(())
}

#[test]
fn test_two_restores_differ_in_era_and_a_new_address_drops_the_api() -> Result {
    let saved = save(versions::STORE_SCHEMA)?;
    let target = tempfile::tempdir()?;
    let mut eras = Vec::new();
    for (name, seconds) in [("first", 0), ("second", 1)] {
        let path = target.path().join(name);
        let mut successor = successor(
            saved.controller,
            UnixMillis::from_ms(1_800_000_000_000 + seconds * 1_000),
        );
        successor.endpoint = Some("10.0.0.9:7000".parse()?);
        successor.revoke = vec![saved.worker, NodeId::new()];
        restore_snapshot(&mut saved.bytes.as_slice(), &path, &saved.root, &successor)?;
        let registry = rusqlite::Connection::open(registry_path(&path))?;
        let api: Option<String> =
            registry.query_row("SELECT api FROM controllers", [], |row| row.get(0))?;
        assert_eq!(api, None);
        let revoked: u64 = registry.query_row(
            "SELECT COUNT(*) FROM nodes WHERE role = 'worker' AND revoked_at IS NOT NULL",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(
            revoked, 2,
            "a revoked host is one that the state may not know"
        );
        eras.push(
            registry.query_row("SELECT generation FROM controller_epoch", [], |row| {
                row.get::<_, u64>(0)
            })?,
        );
    }

    assert!(eras[0] < eras[1]);
    Ok(())
}

#[test]
fn test_a_snapshot_refuses_another_key_a_cut_file_and_another_schema() -> Result {
    let saved = save(versions::STORE_SCHEMA)?;
    let target = tempfile::tempdir()?;
    let other = restore_snapshot(
        &mut saved.bytes.as_slice(),
        &target.path().join("other.db"),
        &SealingKey::random()?,
        &successor(saved.controller, UnixMillis::now()),
    );
    assert!(
        matches!(other, Err(ref error) if error.category() == Category::PermissionDenied),
        "{:?}",
        other.err()
    );

    let cut = &saved.bytes[..saved.bytes.len() - 10];
    let truncated = restore_snapshot(
        &mut &cut[..],
        &target.path().join("cut.db"),
        &saved.root,
        &successor(saved.controller, UnixMillis::now()),
    );
    assert!(truncated.is_err());

    let mut records = saved.bytes.as_slice();
    read_header(&mut records)?;
    // The first record starts with its flags and its length.
    let sealed = saved.bytes.len() - records.len() + 5;
    let mut damaged = saved.bytes.clone();
    damaged[sealed] ^= 1;
    let damaged = restore_snapshot(
        &mut damaged.as_slice(),
        &target.path().join("damaged.db"),
        &saved.root,
        &successor(saved.controller, UnixMillis::now()),
    );
    assert!(
        matches!(&damaged, Err(error) if error.category() == Category::InvalidInput),
        "{:?}",
        damaged.err()
    );

    // The header is readable but not editable: changing the member it names
    // no longer matches the encrypted copy.
    let header = read_header(&mut saved.bytes.as_slice())?;
    let mut edited = header.clone();
    edited.member += 1;
    let encoded = serde_json::to_vec(&header)?;
    let replaced = serde_json::to_vec(&edited)?;
    assert_eq!(encoded.len(), replaced.len());
    let mut changed = saved.bytes.clone();
    changed[12..12 + replaced.len()].copy_from_slice(&replaced);
    let changed = restore_snapshot(
        &mut changed.as_slice(),
        &target.path().join("changed.db"),
        &saved.root,
        &successor(saved.controller, UnixMillis::now()),
    );
    assert!(
        matches!(&changed, Err(error) if error.to_string().contains("header was changed")),
        "{:?}",
        changed.err()
    );

    let older = save(versions::STORE_SCHEMA - 1)?;
    let schema = restore_snapshot(
        &mut older.bytes.as_slice(),
        &target.path().join("schema.db"),
        &older.root,
        &successor(older.controller, UnixMillis::now()),
    );
    assert!(schema.is_err());
    assert!(!target.path().join("schema.db").exists());
    Ok(())
}
