use std::{
    collections::HashSet,
    fs, io,
    ops::Range,
    os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
};

use capsid_core::testing;
use tempfile::TempDir;

use super::*;
use crate::files::create_private;

fn authority(id: u128) -> AuthorityEpoch {
    AuthorityEpoch::from_uuid(Uuid::from_u128(id))
}

fn project(id: u128) -> ProjectId {
    ProjectId::from_uuid(Uuid::from_u128(id))
}

fn secret(id: u128) -> SecretId {
    SecretId::from_uuid(Uuid::from_u128(id))
}

fn context() -> Result<Context> {
    Context::value(authority(1), project(5), secret(2), 1, 1)
}

fn key() -> Result<SealingKey> {
    SealingKey::from_bytes(&[7; 32])
}

fn key_file() -> Result<(TempDir, PathBuf)> {
    let directory = tempfile::Builder::new()
        .prefix("capsid-secret-test-")
        .tempdir()?;
    let path = directory.path().join("host.key");
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)?;
    Write::write_all(&mut file, &[7; 32])?;
    Ok((directory, path))
}

#[test]
fn test_every_context_field_and_purpose_is_authenticated_independently() -> testing::Result {
    let key = key()?;
    let (authority, stranger) = (authority(1), authority(3));
    let (secret, another) = (secret(2), secret(3));
    let (project, other) = (project(5), project(3));
    let envelope = key.seal(context()?, b"credential")?;
    for changed in [
        Context::value(stranger, project, secret, 1, 1)?,
        Context::value(authority, other, secret, 1, 1)?,
        Context::value(authority, project, another, 1, 1)?,
        Context::value(authority, project, secret, 2, 1)?,
        Context::value(authority, project, secret, 1, 2)?,
        Context::project_key(authority, project, 1, 1)?,
        Context::term(authority, 1)?,
        Context::root(authority)?,
    ] {
        assert!(key.open(changed, &envelope).is_err());
    }
    Ok(())
}

#[test]
fn test_any_threshold_of_shares_rebuilds_the_secret_and_fewer_do_not() -> testing::Result {
    let secret = SealingKey::random()?;
    let shares = split(secret.expose(), 5, 3)?;
    assert_eq!(shares.len(), 5);
    for chosen in [[0, 1, 2], [0, 2, 4], [1, 3, 4], [4, 3, 2]] {
        let picked: Vec<_> = chosen.iter().map(|&index| shares[index].clone()).collect();
        assert_eq!(combine(&picked)?.as_slice(), secret.expose());
    }
    assert_ne!(combine(&shares[..2])?.as_slice(), secret.expose());
    Ok(())
}

#[test]
fn test_a_sealed_keyring_refuses_its_root_until_unsealed() -> testing::Result {
    let keyring = Keyring::default();
    assert!(keyring.is_sealed());
    assert!(keyring.root().is_err());
    let shares = split(SealingKey::random()?.expose(), 3, 2)?;
    assert_eq!(keyring.add_share(shares[0].clone()).len(), 1);
    assert_eq!(keyring.add_share(shares[0].clone()).len(), 1);
    assert_eq!(keyring.add_share(shares[1].clone()).len(), 2);
    let root = SealingKey::random()?;
    keyring.unseal(root.clone());
    assert_eq!(keyring.shares_held(), 0);
    assert_eq!(keyring.root()?.expose(), root.expose());
    Ok(())
}

#[test]
fn test_repeated_sealing_uses_distinct_nonces() -> testing::Result {
    let key = key()?;
    let mut nonces = HashSet::new();
    for _ in 0..128 {
        let envelope = key.seal(context()?, b"same plaintext")?;
        assert!(nonces.insert(envelope[8..20].to_vec()));
        assert_eq!(key.open(context()?, &envelope)?.expose(), b"same plaintext");
    }
    Ok(())
}

#[test]
fn test_debug_output_redacts_key_and_plaintext() -> testing::Result {
    let key = key()?;
    let envelope = key.seal(context()?, b"do-not-log")?;
    assert_eq!(format!("{key:?}"), "SealingKey([redacted])");
    assert_eq!(
        format!("{:?}", key.open(context()?, &envelope)?),
        "secret::Value([redacted])"
    );
    Ok(())
}

#[test]
fn test_insecure_permissions_and_writable_parent_are_rejected() -> testing::Result {
    let (directory, path) = key_file()?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o640))?;
    assert!(SealingKey::load(&path).is_err());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o770))?;
    assert!(SealingKey::load(&path).is_err());
    Ok(())
}

#[test]
fn test_missing_truncated_and_oversize_keys_are_never_replaced() -> testing::Result {
    let (_directory, path) = key_file()?;
    for bytes in [vec![], vec![7; 31], vec![7; 33]] {
        fs::write(&path, &bytes)?;
        assert!(SealingKey::load(&path).is_err());
        assert_eq!(fs::read(&path)?, bytes);
    }
    fs::remove_file(&path)?;
    assert!(SealingKey::load(&path).is_err());
    assert!(!path.exists());
    Ok(())
}

#[test]
fn test_explicit_key_creation_is_private_random_and_never_replaces_existing_paths()
-> testing::Result {
    let root = tempfile::tempdir()?;
    let first = root.path().join("first.key");
    let second = root.path().join("second.key");
    SealingKey::generate(&first)?;
    let bytes = fs::read(&first)?;
    assert_eq!(bytes.len(), 32);
    assert_eq!(fs::metadata(&first)?.permissions().mode() & 0o777, 0o600);
    assert!(SealingKey::generate(&first).is_err());
    assert_eq!(fs::read(&first)?, bytes);
    SealingKey::generate(&second)?;
    assert_ne!(bytes, fs::read(&second)?);
    let envelope = SealingKey::load(&first)?.seal(context()?, b"value")?;
    assert!(
        SealingKey::load(&second)?
            .open(context()?, &envelope)
            .is_err()
    );
    let alias = root.path().join("alias");
    symlink(&first, &alias)?;
    assert!(SealingKey::generate(&alias).is_err());
    assert_eq!(fs::read(&first)?, bytes);
    assert_eq!(fs::read_dir(root.path())?.count(), 3);
    Ok(())
}

fn file_binding() -> FileBinding {
    FileBinding {
        artifact: Uuid::from_u128(9),
        file: 1,
    }
}

fn scratch_file(path: &Path) -> io::Result<File> {
    fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)
}

// Seals `source` into a file of its own and returns the file's path.
fn sealed_copy(source: &File, earlier: Option<Earlier<'_>>) -> Result<(TempDir, PathBuf)> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("sealed");
    let target = create_private(&path)?;
    seal_file(&key()?, file_binding(), source, &target, earlier)?;
    Ok((directory, path))
}

fn open_sealed(path: &Path, binding: FileBinding) -> Result<SealedFile> {
    SealedFile::open(&key()?, binding, File::open(path)?)
}

fn open_copy(path: &Path) -> Result<(TempDir, File)> {
    let directory = tempfile::tempdir()?;
    let target = scratch_file(&directory.path().join("opened"))?;
    open_file(&key()?, file_binding(), File::open(path)?, &target)?;
    Ok((directory, target))
}

// A file with data at both ends of a hole of `length` bytes, as a memory
// file is.
fn sparse_file(length: u64) -> Result<(TempDir, File)> {
    let directory = tempfile::tempdir()?;
    let file = scratch_file(&directory.path().join("memory"))?;
    file.write_all_at(b"first page", 0)?;
    file.write_all_at(&[0; 4096], 4096)?;
    file.write_all_at(b"last page", length - 9)?;
    Ok((directory, file))
}

#[test]
fn test_sealed_file_round_trip_keeps_data_and_holes() -> testing::Result {
    let (_source_directory, source) = sparse_file(1 << 26)?;
    let (_sealed_directory, path) = sealed_copy(&source, None)?;
    let sealed = fs::metadata(&path)?;
    assert_eq!(sealed.len(), sealed_length(1 << 26));
    assert!(sealed.blocks() * 512 < 1 << 20);
    assert!(
        !fs::read(&path)?
            .windows(9)
            .any(|window| window == b"last page")
    );

    let (_directory, opened) = open_copy(&path)?;
    assert_eq!(opened.metadata()?.len(), 1 << 26);
    assert!(opened.metadata()?.blocks() * 512 < 1 << 20);
    let mut start = [0; 10];
    opened.read_exact_at(&mut start, 0)?;
    assert_eq!(&start, b"first page");
    let mut end = [0; 9];
    opened.read_exact_at(&mut end, (1 << 26) - 9)?;
    assert_eq!(&end, b"last page");
    Ok(())
}

#[test]
fn test_a_file_of_changes_is_completed_from_the_earlier_one() -> testing::Result {
    let directory = tempfile::tempdir()?;
    let file = scratch_file(&directory.path().join("memory"))?;
    let mut memory = random_bytes(1 << 18)?;
    memory[1 << 17..].fill(0);
    file.write_all_at(&memory, 0)?;
    let (_earlier_directory, path) = sealed_copy(&file, None)?;
    let earlier = File::open(&path)?;
    let header = SealedHeader::open(&key()?, file_binding(), &earlier)?;

    let unchanged = [7; 4096];
    for block in 0..64 {
        file.write_all_at(&unchanged, block << 12)?;
    }
    // In a piece with data, where it becomes zeros, and in one of zeros.
    for (block, content) in [(17, [1; 4096]), (18, [0; 4096]), (40, [2; 4096])] {
        file.write_all_at(&content, block << 12)?;
        let start = usize::try_from(block << 12)?;
        memory[start..start + 4096].copy_from_slice(&content);
    }

    let (_sealed_directory, sealed) = sealed_copy(
        &file,
        Some(Earlier {
            header: &header,
            file: &earlier,
            unchanged: Some(&unchanged),
        }),
    )?;
    let (_opened_directory, opened) = open_copy(&sealed)?;
    let mut read = vec![0; memory.len()];
    opened.read_exact_at(&mut read, 0)?;
    assert!(read == memory);
    Ok(())
}

// A copy of the sealed file at `path` with `change` applied to its bytes.
fn changed(path: &Path, change: impl FnOnce(&mut Vec<u8>)) -> Result<(TempDir, PathBuf)> {
    let mut bytes = fs::read(path)?;
    change(&mut bytes);
    let directory = tempfile::tempdir()?;
    let target = directory.path().join("changed");
    fs::write(&target, bytes)?;
    Ok((directory, target))
}

#[test]
fn test_a_sealed_file_refuses_swapped_edited_zeroed_cut_off_or_earlier_pieces() -> testing::Result {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("data");
    let mut data = random_bytes(200_000)?;
    fs::write(&path, &data)?;
    let (_earlier_directory, earlier) = sealed_copy(&File::open(&path)?, None)?;
    let earlier_file = File::open(&earlier)?;
    let header = SealedHeader::open(&key()?, file_binding(), &earlier_file)?;
    let slot = |index: usize| -> testing::Result<Range<usize>> {
        let (start, length) = open_sealed(&earlier, file_binding())?
            .piece_span(index.try_into()?)
            .ok_or("no such piece")?;
        let start = usize::try_from(start)?;
        Ok(start..start + usize::try_from(length)?)
    };
    let (first, second) = (slot(0)?, slot(1)?);

    // The second piece changes, and the third becomes zeros.
    data[70_000] ^= 1;
    data[131_072..196_608].fill(0);
    fs::write(&path, &data)?;
    let (_sealed_directory, sealed) = sealed_copy(
        &File::open(&path)?,
        Some(Earlier {
            header: &header,
            file: &earlier_file,
            unchanged: None,
        }),
    )?;
    let (_opened_directory, opened) = open_copy(&sealed)?;
    let mut read = vec![0; data.len()];
    opened.read_exact_at(&mut read, 0)?;
    assert_eq!(read, data);

    let earlier = fs::read(&earlier)?;
    let digest = sealed_digest(&File::open(&sealed)?)?;
    let refused = |change: &dyn Fn(&mut Vec<u8>)| -> testing::Result<bool> {
        let (_directory, path) = changed(&sealed, change)?;
        let intact = verify_sealed(&File::open(&path)?, &digest).is_ok_and(|matches| matches);
        let opens = open_sealed(&path, file_binding())
            .is_ok_and(|file| (0..file.pieces()).all(|index| file.piece(index).is_ok()));
        assert_eq!(intact, opens);
        Ok(!opens)
    };

    assert!(!refused(&|_| ())?);
    assert!(refused(&|bytes| {
        let (left, right) = bytes[first.start..].split_at_mut(first.len());
        left.swap_with_slice(&mut right[..first.len()]);
    })?);
    assert!(refused(&|bytes| bytes[second.start + 100] ^= 1)?);
    assert!(refused(&|bytes| bytes[second.clone()].fill(0))?);
    assert!(refused(&|bytes| {
        bytes[second.clone()].copy_from_slice(&earlier[second.clone()]);
    })?);
    // With its entry in the table, too.
    assert!(refused(&|bytes| {
        bytes[116..second.end].copy_from_slice(&earlier[116..second.end]);
    })?);
    assert!(refused(&|bytes| bytes.truncate(bytes.len() - 1))?);
    for offset in [0, 15, 20, 120] {
        assert!(refused(&|bytes| bytes[offset] ^= 1)?);
    }

    for binding in [
        FileBinding {
            artifact: Uuid::from_u128(9),
            file: 2,
        },
        FileBinding {
            artifact: Uuid::from_u128(10),
            file: 1,
        },
    ] {
        assert!(open_sealed(&sealed, binding).is_err());
    }

    let other = directory.path().join("other");
    seal_file(
        &SealingKey::from_bytes(&[8; 32])?,
        file_binding(),
        &File::open(&path)?,
        &scratch_file(&other)?,
        None,
    )?;
    assert!(open_sealed(&other, file_binding()).is_err());
    Ok(())
}

#[test]
fn test_a_key_directory_keeps_private_keys_and_refuses_a_shared_directory() -> testing::Result {
    let parent = tempfile::tempdir()?;
    let directory = KeyDirectory::at(parent.path().join("keys"));
    assert!(directory.read("missing.key")?.is_none());

    let key = SealingKey::random()?;
    directory.write("handed.key", &key)?;
    assert_eq!(
        fs::metadata(directory.path())?.permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        directory
            .read("handed.key")?
            .map(|read| read.expose().to_vec()),
        Some(key.expose().to_vec())
    );
    directory.remove("handed.key")?;
    assert!(directory.read("handed.key")?.is_none());

    directory.ensure("host.key")?;
    let host = directory.read("host.key")?.ok_or("no host key")?;
    directory.ensure("host.key")?;
    assert_eq!(
        directory
            .read("host.key")?
            .map(|again| again.expose().to_vec()),
        Some(host.expose().to_vec())
    );

    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o755))?;
    assert!(directory.read("host.key").is_err());
    Ok(())
}

#[test]
fn test_a_volume_key_opens_only_for_its_volume() -> testing::Result {
    let sealing = SealingKey::random()?;
    let key = SealingKey::random()?;
    let context = |volume| {
        let volume = VolumeKeyId::from_uuid(Uuid::from_u128(volume));
        Context::volume_key(authority(1), project(2), volume, 1)
    };
    let envelope = sealing.seal_key(context(3)?, &key)?;
    assert_eq!(
        sealing.open_key(context(3)?, &envelope)?.expose(),
        key.expose()
    );
    assert!(sealing.open_key(context(4)?, &envelope).is_err());
    Ok(())
}
