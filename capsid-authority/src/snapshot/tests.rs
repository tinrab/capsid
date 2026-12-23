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
}

fn save(schema: u32) -> Result<Saved> {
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
    tx.execute("INSERT INTO controller_epoch VALUES (1, 7)", [])?;
    tx.execute(
        "INSERT INTO controllers (member, node, address) VALUES (1, 'a', 'a:1'), (2, 'b', 'b:1')",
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
        controller: NodeId::new(),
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
    })
}

#[test]
fn test_a_restored_controller_is_the_only_voter_in_a_new_era() -> Result {
    let saved = save(versions::STORE_SCHEMA)?;
    let header = read_header(&mut saved.bytes.as_slice())?;
    assert_eq!(header.authority, saved.epoch);

    let target = tempfile::tempdir()?;
    let path = StateRoot::new(target.path()).controller_db();
    let mut written = Vec::new();
    restore_snapshot(
        &mut saved.bytes.as_slice(),
        &path,
        &saved.root,
        |identity| {
            written = identity.to_vec();
            Ok(())
        },
    )?;
    assert_eq!(written, IDENTITY);

    let authority = Authority::isolated(&path)?;
    assert!(authority.leadership().is_leader());
    assert_eq!(authority.0.epoch, saved.epoch);
    let controller = ReplicatedConnection::open_controller(&authority)?;
    let channel: String = controller.query_row(
        "SELECT record FROM execution_channels WHERE node = 'node-a'",
        [],
        |row| row.get(0),
    )?;
    let channel: serde_json::Value = serde_json::from_str(&channel)?;
    assert_eq!(channel["adopt"], true);
    let registry = ReplicatedConnection::open_registry(&authority)?;
    let generation: i64 =
        registry.query_row("SELECT generation FROM controller_epoch", [], |row| {
            row.get(0)
        })?;
    assert_eq!(generation, 1 << 32);
    let members: i64 =
        registry.query_row("SELECT COUNT(*) FROM controllers", [], |row| row.get(0))?;
    assert_eq!(members, 1);

    // The restored controller leads alone and keeps replicating.
    drop(controller);
    let mut controller = ReplicatedConnection::open_controller(&authority)?;
    let tx = controller.write()?;
    tx.execute("DELETE FROM execution_channels", [])?;
    tx.commit()?;

    // A restore writes only into an empty place.
    let again = restore_snapshot(&mut saved.bytes.as_slice(), &path, &saved.root, |_| Ok(()));
    assert!(again.is_err());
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
        |_| Ok(()),
    );
    assert!(
        matches!(other, Err(ref error) if error.category() == Category::PermissionDenied),
        "{other:?}"
    );

    let cut = &saved.bytes[..saved.bytes.len() - 10];
    let truncated = restore_snapshot(
        &mut &cut[..],
        &target.path().join("cut.db"),
        &saved.root,
        |_| Ok(()),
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
        |_| Ok(()),
    );
    assert!(
        matches!(&damaged, Err(error) if error.category() == Category::InvalidInput),
        "{damaged:?}"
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
        |_| Ok(()),
    );
    assert!(
        matches!(&changed, Err(error) if error.to_string().contains("header was changed")),
        "{changed:?}"
    );

    let older = save(versions::STORE_SCHEMA - 1)?;
    let schema = restore_snapshot(
        &mut older.bytes.as_slice(),
        &target.path().join("schema.db"),
        &older.root,
        |_| Ok(()),
    );
    assert!(schema.is_err());
    assert!(!target.path().join("schema.db").exists());
    Ok(())
}
