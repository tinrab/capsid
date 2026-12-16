use std::{
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
};

use capsid_core::{testing::Result, units::GIB};
use capsid_host::{StateRoot, StorageOptions, secret::SealingKey};
use capsid_model::{RuntimeMode, checkpoint::Manifest};
use capsid_runtime::firecracker::{
    PRIVATE_DISK, RESTORE_MACHINE, RESTORE_MEMORY, SNAPSHOT_MACHINE, SNAPSHOT_MEMORY,
};

use super::*;
use crate::fixtures::captured;

fn state(temporary: &tempfile::TempDir) -> Result<StateRoot> {
    let root = StateRoot::new(temporary.path());
    let options = StorageOptions {
        checkpoint_bytes: Some(GIB),
        headroom_bytes: Some(0),
    };
    capsid_host::atomic_json(&root.storage_options(), &options)?;
    Ok(root)
}

// A capture's stage, holding the plaintext of the checkpoint `manifest`.
fn stage(root: &StateRoot, manifest: &Manifest) -> Result<PathBuf> {
    let stage = root.attempt(manifest.source_attempt).join("stage");
    fs::create_dir_all(&stage)?;
    fs::write(stage.join(SNAPSHOT_MEMORY), b"guest memory")?;
    fs::write(stage.join(SNAPSHOT_MACHINE), b"vcpu state")?;
    fs::write(stage.join(PRIVATE_DISK), b"filesystem")?;
    Ok(stage)
}

fn vm(root: &StateRoot, name: &str) -> Result<PathBuf> {
    let vm = root.attempts().join(name);
    fs::create_dir_all(&vm)?;
    Ok(vm)
}

fn link_into(root: &StateRoot, manifest: &Manifest, vm: &Path) -> Result<()> {
    let lock = lock(root, manifest.id)?;
    link(
        &directory(root, manifest.id),
        vm,
        &vm.join(PRIVATE_DISK),
        RuntimeMode::DiagnosticUnjailed,
        &lock,
    )?;
    Ok(())
}

#[test]
fn test_restores_link_one_kept_capture() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = state(&temporary)?;
    let manifest = captured(&root)?;
    keep(&root, &manifest, &stage(&root, &manifest)?)?;
    let first = vm(&root, "first")?;
    let second = vm(&root, "second")?;
    link_into(&root, &manifest, &first)?;
    link_into(&root, &manifest, &second)?;

    let memory = fs::metadata(first.join(RESTORE_MEMORY))?;
    assert_eq!(
        memory.ino(),
        fs::metadata(second.join(RESTORE_MEMORY))?.ino()
    );
    assert_eq!(memory.nlink(), 3);
    assert_eq!(fs::read(second.join(RESTORE_MACHINE))?, b"vcpu state");
    assert_eq!(memory.mode() & 0o777, 0o400);

    // Each restore writes its own disk.
    fs::write(first.join(PRIVATE_DISK), b"changed")?;
    assert_eq!(fs::read(second.join(PRIVATE_DISK))?, b"filesystem");
    Ok(())
}

#[test]
fn test_the_sweep_keeps_linked_and_recent_copies() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = state(&temporary)?;
    let manifest = captured(&root)?;
    keep(&root, &manifest, &stage(&root, &manifest)?)?;
    let restored = vm(&root, "restored")?;
    link_into(&root, &manifest, &restored)?;

    sweep(&root)?;
    evict_unused(&root)?;
    assert!(directory(&root, manifest.id).exists());

    // Unlinked just now, it waits out its idle time for the sweep, but room
    // for a capture may take it at once.
    fs::remove_file(restored.join(RESTORE_MEMORY))?;
    fs::remove_file(restored.join(RESTORE_MACHINE))?;
    sweep(&root)?;
    assert!(directory(&root, manifest.id).exists());
    evict_unused(&root)?;
    assert!(!directory(&root, manifest.id).exists());
    Ok(())
}

#[test]
fn test_a_removed_checkpoint_takes_its_copy_but_not_running_links() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = state(&temporary)?;
    let manifest = captured(&root)?;
    keep(&root, &manifest, &stage(&root, &manifest)?)?;
    let restored = vm(&root, "restored")?;
    link_into(&root, &manifest, &restored)?;

    fs::remove_dir_all(root.checkpoint(manifest.id))?;
    sweep(&root)?;
    assert!(!directory(&root, manifest.id).exists());
    assert_eq!(fs::read(restored.join(RESTORE_MEMORY))?, b"guest memory");

    let other = captured(&root)?;
    keep(&root, &other, &stage(&root, &other)?)?;
    remove(&root, other.id)?;
    assert!(!directory(&root, other.id).exists());
    Ok(())
}

#[test]
fn test_a_copy_is_opened_once_from_the_sealed_files() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = state(&temporary)?;
    let mut manifest = captured(&root)?;
    let key = SealingKey::random()?;
    let sealed = root.checkpoint(manifest.id);
    let plain = stage(&root, &manifest)?;
    for name in [SNAPSHOT_MEMORY, SNAPSHOT_MACHINE, PRIVATE_DISK] {
        fs::remove_file(sealed.join(name))?;
        keys::seal(
            &key,
            keys::binding(manifest.id, name)?,
            &plain.join(name),
            &sealed.join(name),
        )?;
    }

    manifest.memory.size_bytes = fs::metadata(sealed.join(SNAPSHOT_MEMORY))?.len();
    // The ledger keeps its directory private.
    fs::set_permissions(root.checkpoints(), fs::Permissions::from_mode(0o700))?;
    let lock = lock(&root, manifest.id)?;
    let copy = ensure(&root, &manifest, &key, &lock)?;
    assert_eq!(fs::read(copy.join(SNAPSHOT_MEMORY))?, b"guest memory");
    assert_eq!(fs::read(copy.join(PRIVATE_DISK))?, b"filesystem");
    let first = fs::metadata(copy.join(SNAPSHOT_MEMORY))?.ino();

    let again = ensure(&root, &manifest, &key, &lock)?;
    assert_eq!(fs::metadata(again.join(SNAPSHOT_MEMORY))?.ino(), first);
    Ok(())
}
