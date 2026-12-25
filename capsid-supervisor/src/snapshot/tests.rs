use std::{
    fs::{self, File},
    os::unix::fs::PermissionsExt as _,
    path::PathBuf,
    time::SystemTime,
};

use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId,
    checkpoint::{Artifact, Compatibility},
    versions,
};
use capsid_protocol::{CheckpointId, ContentDigest};
use capsid_transfer::MANIFEST;

use crate::snapshot::{LOCK, Manifest, remove, sweep};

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
    sweep(&state_root)?;
    assert!(!path.exists());
    Ok(())
}
