use std::{
    collections::HashSet,
    fs, io,
    num::NonZeroU64,
    os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
};

use capsid_core::{Category, testing};
use capsid_model::SecretReference;
use rustix::fs::{CWD, FileType, mknodat};

use super::*;
use crate::secret::shamir::MAX_SHARES;

fn context() -> Result<Context> {
    Context::value(
        Uuid::from_u128(1),
        Uuid::from_u128(5),
        Uuid::from_u128(2),
        1,
        1,
    )
}

fn key() -> Result<SealingKey> {
    SealingKey::from_bytes(&[7; 32])
}

fn key_file() -> Result<(tempfile::TempDir, PathBuf)> {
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
fn test_loaded_key_decrypts_after_independent_reload() -> testing::Result {
    let (_directory, path) = key_file()?;
    let envelope = SealingKey::load(&path)?.seal(context()?, b"database-password")?;
    assert_eq!(
        SealingKey::load(&path)?
            .open(context()?, &envelope)?
            .expose(),
        b"database-password"
    );
    assert!(
        !envelope
            .windows(b"database-password".len())
            .any(|bytes| bytes == b"database-password")
    );
    Ok(())
}

#[test]
fn test_every_changed_envelope_byte_is_rejected() -> testing::Result {
    let key = key()?;
    let envelope = key.seal(context()?, b"credential")?;
    for index in 0..envelope.len() {
        let mut changed = envelope.clone();
        changed[index] ^= 1;
        assert!(key.open(context()?, &changed).is_err(), "byte {index}");
    }
    Ok(())
}

#[test]
fn test_every_context_field_and_purpose_is_authenticated_independently() -> testing::Result {
    let key = key()?;
    let (authority, project, secret) = (Uuid::from_u128(1), Uuid::from_u128(5), Uuid::from_u128(2));
    let envelope = key.seal(context()?, b"credential")?;
    for changed in [
        Context::value(Uuid::from_u128(3), project, secret, 1, 1)?,
        Context::value(authority, Uuid::from_u128(3), secret, 1, 1)?,
        Context::value(authority, project, Uuid::from_u128(3), 1, 1)?,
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
fn test_a_key_sealed_under_another_opens_only_in_its_context() -> testing::Result {
    let (root, term) = (SealingKey::random()?, SealingKey::random()?);
    let authority = Uuid::from_u128(1);
    let envelope = root.seal_key(Context::term(authority, 1)?, &term)?;
    let opened = root.open_key(Context::term(authority, 1)?, &envelope)?;
    assert_eq!(opened.expose(), term.expose());
    assert!(
        root.open_key(Context::term(authority, 2)?, &envelope)
            .is_err()
    );
    assert!(
        term.open_key(Context::term(authority, 1)?, &envelope)
            .is_err()
    );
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
    let parsed: Vec<_> = shares
        .iter()
        .map(|share| share.encode().parse::<Share>())
        .collect::<Result<_>>()?;
    assert_eq!(combine(&parsed[2..])?.as_slice(), secret.expose());
    assert!(combine(&[shares[0].clone(), shares[0].clone()]).is_err());
    assert!(split(secret.expose(), 3, 4).is_err());
    assert!(split(secret.expose(), MAX_SHARES + 1, 2).is_err());
    assert!(split(secret.expose(), 3, 0).is_err());
    for invalid in ["", "00ab", "1", "zz00", "01abc"] {
        assert!(invalid.parse::<Share>().is_err(), "{invalid}");
    }
    assert_eq!(format!("{:?}", shares[0]), "Share(1, [redacted])");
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
fn test_different_key_cannot_decrypt_and_error_contains_no_value() -> testing::Result {
    let envelope = key()?.seal(context()?, b"sensitive-value")?;
    let error = SealingKey::from_bytes(&[8; 32])?
        .open(context()?, &envelope)
        .err()
        .ok_or_else(|| io::Error::other("expected authentication rejection"))?;
    assert_eq!(error.to_string(), "secret authentication failed");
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
fn test_empty_and_maximum_binary_values_round_trip_and_oversize_is_rejected() -> testing::Result {
    let key = key()?;
    for plaintext in [vec![], vec![0xff; MAX_SECRET_BYTES]] {
        let envelope = key.seal(context()?, &plaintext)?;
        assert_eq!(key.open(context()?, &envelope)?.expose(), plaintext);
    }
    assert!(
        key.seal(context()?, &vec![0; MAX_SECRET_BYTES + 1])
            .is_err()
    );
    assert!(
        key.open(context()?, &vec![0; MAX_SECRET_BYTES + 37])
            .is_err()
    );
    for size in 0..36 {
        assert!(key.open(context()?, &vec![0; size]).is_err());
    }
    Ok(())
}

#[test]
fn test_zero_context_identities_and_numbers_are_rejected() {
    let (authority, project, secret) = (Uuid::from_u128(1), Uuid::from_u128(5), Uuid::from_u128(2));
    assert!(Context::value(Uuid::nil(), project, secret, 1, 1).is_err());
    assert!(Context::value(authority, Uuid::nil(), secret, 1, 1).is_err());
    assert!(Context::value(authority, project, Uuid::nil(), 1, 1).is_err());
    assert!(Context::value(authority, project, secret, 0, 1).is_err());
    assert!(Context::value(authority, project, secret, 1, 0).is_err());
    assert!(Context::term(authority, 0).is_err());
    assert!(Context::project_key(authority, project, 0, 1).is_err());
    assert!(Context::root(Uuid::nil()).is_err());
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
fn test_file_links_and_parent_symlinks_are_rejected() -> testing::Result {
    let (directory, path) = key_file()?;
    let alias = directory.path().join("alias");
    symlink(&path, &alias)?;
    assert!(SealingKey::load(&alias).is_err());
    fs::remove_file(&alias)?;
    fs::hard_link(&path, &alias)?;
    assert!(SealingKey::load(&path).is_err());
    fs::remove_file(&alias)?;
    symlink(directory.path(), &alias)?;
    assert!(SealingKey::load(&alias.join("host.key")).is_err());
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
fn test_special_file_is_rejected_without_waiting_for_a_writer() -> testing::Result {
    let (_directory, path) = key_file()?;
    fs::remove_file(&path)?;
    mknodat(CWD, &path, FileType::Fifo, Mode::RUSR | Mode::WUSR, 0)?;
    assert!(SealingKey::load(&path).is_err());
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

#[test]
fn test_reference_text_round_trips_and_rejects_invalid_or_unsupported_selections() -> testing::Result
{
    let reference = SecretReference {
        id: Uuid::from_u128(4),
        revision: NonZeroU64::MIN,
    };
    assert_eq!(reference.to_string().parse::<SecretReference>()?, reference);
    for value in [
        "",
        "password",
        "00000000-0000-0000-0000-000000000004:0",
        "00000000-0000-0000-0000-000000000000:1",
        "00000000-0000-0000-0000-000000000004:9223372036854775808",
    ] {
        assert!(value.parse::<SecretReference>().is_err());
    }
    Ok(())
}

#[test]
fn test_input_preserves_binary_bytes_and_rejects_excess_data() -> testing::Result {
    let input = b"password\0\xff\n";
    assert_eq!(Value::read_from(input.as_slice())?.expose(), input);
    assert_eq!(
        Value::read_from(vec![0xff; MAX_SECRET_BYTES].as_slice())?
            .expose()
            .len(),
        MAX_SECRET_BYTES
    );
    assert!(Value::read_from(vec![0xff; MAX_SECRET_BYTES + 1].as_slice()).is_err());
    Ok(())
}

#[test]
fn test_private_read_accepts_an_owned_file_and_rejects_links_modes_and_oversize() -> testing::Result
{
    let (directory, path) = key_file()?;
    assert_eq!(read_private(&path, 32)?.as_slice(), &[7; 32]);
    assert_eq!(
        read_private(&path, 31)
            .map_err(|error| error.category())
            .err(),
        Some(Category::PermissionDenied)
    );

    let alias = directory.path().join("alias");
    symlink(&path, &alias)?;
    assert!(read_private(&alias, 32).is_err());
    fs::remove_file(&alias)?;
    fs::hard_link(&path, &alias)?;
    assert!(read_private(&path, 32).is_err());
    fs::remove_file(&alias)?;

    for mode in [0o640, 0o604, 0o4600] {
        fs::set_permissions(&path, fs::Permissions::from_mode(mode))?;
        assert!(read_private(&path, 32).is_err(), "mode {mode:o}");
    }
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
fn sealed_copy(source: &File) -> Result<(tempfile::TempDir, PathBuf)> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("sealed");
    seal_file(&key()?, file_binding(), source, &scratch_file(&path)?)?;
    Ok((directory, path))
}

fn open_sealed(path: &Path, binding: FileBinding) -> Result<SealedFile> {
    SealedFile::open(&key()?, binding, File::open(path)?)
}

fn open_copy(path: &Path) -> Result<(tempfile::TempDir, File)> {
    let directory = tempfile::tempdir()?;
    let target = scratch_file(&directory.path().join("opened"))?;
    open_file(&key()?, file_binding(), File::open(path)?, &target)?;
    Ok((directory, target))
}

// A file with data at both ends of a hole of `length` bytes, as a memory
// file is.
fn sparse_file(length: u64) -> Result<(tempfile::TempDir, File)> {
    let directory = tempfile::tempdir()?;
    let file = scratch_file(&directory.path().join("memory"))?;
    file.write_all_at(b"first page", 0)?;
    file.write_all_at(&[0; 4096], 4096)?;
    file.write_all_at(b"last page", length - 9)?;
    Ok((directory, file))
}

#[test]
fn test_sealed_file_round_trip_keeps_data_and_holes() -> testing::Result {
    let (_source_directory, source) = sparse_file(1 << 30)?;
    let (_sealed_directory, path) = sealed_copy(&source)?;
    let sealed = fs::metadata(&path)?;
    assert_eq!(sealed.len(), sealed_length(1 << 30));
    assert!(sealed.blocks() * 512 < 1 << 20);
    assert!(
        !fs::read(&path)?
            .windows(9)
            .any(|window| window == b"last page")
    );

    let (_directory, opened) = open_copy(&path)?;
    assert_eq!(opened.metadata()?.len(), 1 << 30);
    assert!(opened.metadata()?.blocks() * 512 < 1 << 20);
    let mut start = [0; 10];
    opened.read_exact_at(&mut start, 0)?;
    assert_eq!(&start, b"first page");
    let mut end = [0; 9];
    opened.read_exact_at(&mut end, (1 << 30) - 9)?;
    assert_eq!(&end, b"last page");
    Ok(())
}

#[test]
fn test_a_sealed_map_larger_than_one_envelope_opens() -> testing::Result {
    // Enough pieces that their map takes two envelopes.
    let length = (PIECE_BYTES * 8 + 1) * PIECE_BYTES;
    let (_source_directory, source) = sparse_file(length)?;
    let (_sealed_directory, path) = sealed_copy(&source)?;
    let sealed = open_sealed(&path, file_binding())?;
    assert_eq!(sealed.length(), length);
    let last = sealed.pieces() - 1;
    assert!(sealed.holds_data(0) && sealed.holds_data(last));
    assert!(!sealed.holds_data(last - 1));
    let piece = sealed.piece(last)?.ok_or("the last piece holds data")?;
    assert!(piece.expose().ends_with(b"last page"));
    Ok(())
}

#[test]
fn test_a_sealed_file_opens_any_single_piece() -> testing::Result {
    let directory = tempfile::tempdir()?;
    let source = scratch_file(&directory.path().join("data"))?;
    let data: Vec<u8> = (1..=250_u8).cycle().take(200_000).collect();
    source.write_all_at(&data, 0)?;
    source.write_all_at(&vec![0; 65_536], PIECE_BYTES)?;
    let (_sealed_directory, path) = sealed_copy(&source)?;
    let sealed = open_sealed(&path, file_binding())?;
    assert_eq!(sealed.pieces(), 4);
    assert!(sealed.piece(1)?.is_none());
    let last = sealed.piece(3)?.ok_or("the last piece holds data")?;
    assert_eq!(last.expose(), &data[3 * 65_536..]);
    let first = sealed.piece(0)?.ok_or("the first piece holds data")?;
    assert_eq!(first.expose(), &data[..65_536]);
    assert!(sealed.piece(4).is_err());
    Ok(())
}

#[test]
fn test_a_sealed_file_of_nothing_opens_empty() -> testing::Result {
    let directory = tempfile::tempdir()?;
    let empty = File::create(directory.path().join("empty"))?;
    let (_sealed_directory, path) = sealed_copy(&empty)?;
    assert_eq!(open_sealed(&path, file_binding())?.pieces(), 0);
    let (_opened_directory, opened) = open_copy(&path)?;
    assert_eq!(opened.metadata()?.len(), 0);
    Ok(())
}

// A copy of the sealed file at `path` with `change` applied to its bytes.
fn changed(path: &Path, change: impl FnOnce(&mut Vec<u8>)) -> Result<(tempfile::TempDir, PathBuf)> {
    let mut bytes = fs::read(path)?;
    change(&mut bytes);
    let directory = tempfile::tempdir()?;
    let target = directory.path().join("changed");
    fs::write(&target, bytes)?;
    Ok((directory, target))
}

#[test]
fn test_a_sealed_file_refuses_swapped_edited_zeroed_or_cut_off_pieces() -> testing::Result {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("data");
    let data: Vec<u8> = (1..=250_u8).cycle().take(200_000).collect();
    fs::write(&path, &data)?;
    let (_sealed_directory, sealed) = sealed_copy(&File::open(&path)?)?;
    let (_opened_directory, opened) = open_copy(&sealed)?;
    let mut read = vec![0; data.len()];
    opened.read_exact_at(&mut read, 0)?;
    assert_eq!(read, data);

    let length = fs::metadata(&sealed)?.len();
    let slot = usize::try_from(PIECE_BYTES)? + ENVELOPE_OVERHEAD;
    let first = usize::try_from(length)? - 3 * slot - (200_000 - 3 * 65_536) - ENVELOPE_OVERHEAD;
    let refused = |change: &dyn Fn(&mut Vec<u8>)| -> testing::Result<bool> {
        let (_directory, path) = changed(&sealed, change)?;
        let Ok(file) = open_sealed(&path, file_binding()) else {
            return Ok(true);
        };
        Ok((0..file.pieces()).any(|index| file.piece(index).is_err()))
    };

    assert!(!refused(&|_| ())?);
    assert!(refused(&|bytes| {
        let (left, right) = bytes[first..].split_at_mut(slot);
        left.swap_with_slice(&mut right[..slot]);
    })?);
    assert!(refused(&|bytes| bytes[first + slot + 100] ^= 1)?);
    assert!(refused(
        &|bytes| bytes[first + slot..first + 2 * slot].fill(0)
    )?);
    assert!(refused(&|bytes| bytes.truncate(bytes.len() - 1))?);
    assert!(refused(&|bytes| bytes[20] ^= 1)?);
    assert!(refused(&|bytes| bytes[15] ^= 1)?);
    assert!(refused(&|bytes| bytes[0] ^= 1)?);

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
fn test_a_volume_cipher_key_is_fixed_by_its_data_key() -> testing::Result {
    let key = SealingKey::from_bytes(&[7; KEY_BYTES])?;
    let cipher = key.volume_cipher_key()?;
    assert_eq!(*cipher, *key.volume_cipher_key()?);
    assert_ne!(*cipher, *SealingKey::random()?.volume_cipher_key()?);
    assert_ne!(cipher[..KEY_BYTES], cipher[KEY_BYTES..]);
    Ok(())
}

#[test]
fn test_a_volume_key_opens_only_for_its_volume() -> testing::Result {
    let project = SealingKey::random()?;
    let key = SealingKey::random()?;
    let context = |volume| Context::volume_key(Uuid::from_u128(1), Uuid::from_u128(2), volume, 1);
    let envelope = project.seal_key(context(Uuid::from_u128(3))?, &key)?;
    assert_eq!(
        project
            .open_key(context(Uuid::from_u128(3))?, &envelope)?
            .expose(),
        key.expose()
    );
    assert!(
        project
            .open_key(context(Uuid::from_u128(4))?, &envelope)
            .is_err()
    );
    Ok(())
}
