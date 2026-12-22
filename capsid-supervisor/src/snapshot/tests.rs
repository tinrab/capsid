use std::{
    fs::{self, File},
    os::unix::fs::PermissionsExt as _,
    path::PathBuf,
    time::{Duration, SystemTime},
};

use capsid_checkpoint::keys;
use capsid_core::{testing::Result, units::MIB};
use capsid_host::{STAGING_GRACE, StateRoot, secret::KeyDirectory};
use capsid_model::{
    AttemptId,
    checkpoint::{Artifact, Compatibility},
    versions,
};
use capsid_protocol::{CheckpointId, ContentDigest};
use capsid_transfer::MANIFEST;

use crate::snapshot::{IDLE_TTL, LOCK, Manifest, Opening, make_room, opening, remove, sweep};

fn manifest(bytes: u64) -> Result<Manifest> {
    Ok(Manifest {
        schema_version: versions::STATE_RECORD,
        key: ContentDigest::of(b"key"),
        checkpoint: CheckpointId::new(),
        source_attempt: AttemptId::new(),
        after_setup: false,
        host_boot_id: capsid_host::boot_id()?,
        compatibility: Some(Compatibility {
            uid: 0,
            architecture: String::new(),
            kernel: String::new(),
            cpu_digest: ContentDigest::of(b"cpu"),
            firecracker: Artifact {
                size_bytes: 0,
                digest: ContentDigest::of(b"vmm"),
            },
        }),
        sockets: Vec::new(),
        memory_bytes: bytes,
        machine_bytes: 0,
        disk_bytes: 0,
        host_key: None,
    })
}

fn publish(state: &StateRoot, name: &str, bytes: u64, used: SystemTime) -> Result<PathBuf> {
    let path = state
        .snapshots()
        .join(ContentDigest::of(name.as_bytes()).hex());
    fs::create_dir_all(&path)?;
    capsid_host::atomic_json(&path.join(MANIFEST), &manifest(bytes)?)?;
    File::open(path.join(MANIFEST))?.set_modified(used)?;
    Ok(path)
}

#[test]
fn test_a_sealed_snapshot_opens_only_under_the_host_key_that_sealed_it() -> Result {
    let state = tempfile::tempdir()?;
    let state_root = StateRoot::new(state.path());
    let directory = KeyDirectory::of(&state_root);
    let result = (|| {
        let mut sealed = manifest(1)?;
        assert!(matches!(opening(&state_root, &sealed)?, Opening::Plain));

        sealed.host_key = Some(ContentDigest::of(b"a key this host never had"));
        assert!(matches!(opening(&state_root, &sealed)?, Opening::Stale));
        if !KeyDirectory::memory_backed()? {
            return Ok(());
        }

        keys::ensure_host_key(&state_root)?;
        let key = keys::host_key(&state_root)?.ok_or("no host key")?;
        assert!(matches!(opening(&state_root, &sealed)?, Opening::Stale));
        sealed.host_key = Some(ContentDigest::of(key.expose()));
        assert!(matches!(opening(&state_root, &sealed)?, Opening::Sealed(_)));

        // A host boot empties the directory, and a new key opens nothing older.
        directory.remove("host.key")?;
        keys::ensure_host_key(&state_root)?;
        assert!(matches!(opening(&state_root, &sealed)?, Opening::Stale));
        Ok(())
    })();
    let _ = fs::remove_dir_all(directory.path());
    result
}

#[test]
fn test_room_for_a_capture_removes_the_least_recently_restored_snapshots() -> Result {
    let state = tempfile::tempdir()?;
    let state_root = StateRoot::new(state.path());
    let now = SystemTime::now();
    let gib = 1024 * MIB;
    let old = publish(&state_root, "old", 3 * gib, now - Duration::from_secs(60))?;
    let new = publish(&state_root, "new", gib, now)?;
    // A quarter of the 12 GiB that are free and the 4 GiB that snapshots hold.
    make_room(&state_root, gib, 12 * gib)?;
    assert!(!old.exists());
    assert!(new.exists());
    assert!(make_room(&state_root, 5 * gib, 12 * gib).is_err());
    assert!(new.exists());
    Ok(())
}

#[test]
fn test_a_sweep_removes_idle_snapshots_and_dead_staging() -> Result {
    let state = tempfile::tempdir()?;
    let state_root = StateRoot::new(state.path());
    let now = SystemTime::now();
    let idle = publish(
        &state_root,
        "idle",
        1,
        now - IDLE_TTL - Duration::from_secs(1),
    )?;
    let used = publish(&state_root, "used", 1, now)?;
    let staging = state_root.snapshots().join(".dead.capture");
    fs::create_dir_all(&staging)?;
    File::open(&staging)?.set_modified(now - STAGING_GRACE - Duration::from_secs(1))?;
    let live = state_root.snapshots().join(".live.capture");
    fs::create_dir_all(&live)?;
    assert_eq!(sweep(&state_root)?, 1);
    assert!(!idle.exists());
    assert!(used.exists());
    assert!(!staging.exists());
    assert!(live.exists());
    Ok(())
}

#[test]
fn test_a_snapshot_stays_while_a_sandbox_loads_it_and_goes_whatever_its_modes() -> Result {
    let state = tempfile::tempdir()?;
    let state_root = StateRoot::new(state.path());
    let path = publish(&state_root, "loading", 1, SystemTime::now())?;
    let closed = path.join("saved/upper");
    fs::create_dir_all(closed.join("inner"))?;
    fs::set_permissions(&closed, fs::Permissions::from_mode(0o000))?;
    let hold = capsid_host::try_lock_file_shared(&path.join(LOCK))?;
    assert!(hold.is_some());
    assert!(!remove(&path)?);
    assert!(closed.exists());
    assert!(!path.join(MANIFEST).exists());
    drop(hold);
    assert_eq!(sweep(&state_root)?, 1);
    assert!(!path.exists());
    Ok(())
}
