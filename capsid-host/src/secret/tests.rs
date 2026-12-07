use std::{
    collections::HashSet,
    fs, io,
    net::Shutdown,
    num::NonZeroU64,
    os::unix::{
        fs::{OpenOptionsExt, PermissionsExt, symlink},
        net::UnixStream,
    },
    path::PathBuf,
};

use capsid_model::{AttemptId, Category, InstanceId, InstanceSpec, SecretReference};

use super::*;
use crate::{secret::shamir::MAX_SHARES, testing};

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
        .map(|share| Share::parse(&share.encode()))
        .collect::<Result<_>>()?;
    assert_eq!(combine(&parsed[2..])?.as_slice(), secret.expose());
    assert!(combine(&[shares[0].clone(), shares[0].clone()]).is_err());
    assert!(split(secret.expose(), 3, 4).is_err());
    assert!(split(secret.expose(), MAX_SHARES + 1, 2).is_err());
    assert!(split(secret.expose(), 3, 0).is_err());
    for invalid in ["", "00ab", "1", "zz00", "01abc"] {
        assert!(Share::parse(invalid).is_err(), "{invalid}");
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
fn test_zero_context_identities_and_numbers_are_rejected() -> testing::Result {
    let (authority, project, secret) = (Uuid::from_u128(1), Uuid::from_u128(5), Uuid::from_u128(2));
    assert!(Context::value(Uuid::nil(), project, secret, 1, 1).is_err());
    assert!(Context::value(authority, Uuid::nil(), secret, 1, 1).is_err());
    assert!(Context::value(authority, project, Uuid::nil(), 1, 1).is_err());
    assert!(Context::value(authority, project, secret, 0, 1).is_err());
    assert!(Context::value(authority, project, secret, 1, 0).is_err());
    assert!(Context::term(authority, 0).is_err());
    assert!(Context::project_key(authority, project, 0, 1).is_err());
    assert!(Context::root(Uuid::nil()).is_err());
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
    rustix::fs::mknodat(
        rustix::fs::CWD,
        &path,
        rustix::fs::FileType::Fifo,
        Mode::RUSR | Mode::WUSR,
        0,
    )?;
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

fn handoff_fixture() -> Result<(InstanceSpec, LaunchEnvironment)> {
    let mut spec: InstanceSpec = serde_json::from_value(serde_json::json!({
        "name":"bound", "image":format!("sha256:{}", "a".repeat(64)), "argv":["/bin/true"], "environment":{"LANG":"C"},
        "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))
    .map_err(io::Error::other)?;
    spec.secret_environment.insert(
        "TOKEN".into(),
        SecretReference {
            id: Uuid::new_v4(),
            revision: NonZeroU64::MIN,
        },
    );
    let mut environment = LaunchEnvironment::new(&spec.environment);
    environment.insert_secret("TOKEN", b"private-handoff-value")?;
    Ok((spec, environment))
}

#[test]
fn test_inherited_socket_handoff_preserves_exact_values_and_scope() -> testing::Result {
    let (spec, environment) = handoff_fixture()?;
    let instance = InstanceId::new();
    let attempt = AttemptId::new();
    let (mut sender, mut receiver) = UnixStream::pair()?;
    send_launch_environment(&mut sender, instance, attempt, &environment)?;
    sender.shutdown(Shutdown::Write)?;
    let received = receive_launch_environment(&mut receiver, instance, attempt, &spec)?;
    assert_eq!(received.expose(), environment.expose());
    assert_eq!(spec.environment.len(), 1);
    assert!(
        !serde_json::to_string(&spec)
            .map_err(io::Error::other)?
            .contains("private-handoff-value")
    );
    Ok(())
}

#[test]
fn test_inherited_handoff_rejects_wrong_attempt_or_instance() -> testing::Result {
    let (spec, environment) = handoff_fixture()?;
    let instance = InstanceId::new();
    let attempt = AttemptId::new();
    for (sent_instance, sent_attempt) in
        [(instance, AttemptId::new()), (InstanceId::new(), attempt)]
    {
        let (mut sender, mut receiver) = UnixStream::pair()?;
        send_launch_environment(&mut sender, sent_instance, sent_attempt, &environment)?;
        sender.shutdown(Shutdown::Write)?;
        assert!(receive_launch_environment(&mut receiver, instance, attempt, &spec).is_err());
    }
    Ok(())
}

#[test]
fn test_inherited_handoff_cannot_change_ordinary_values_or_add_unbound_names() -> testing::Result {
    let (spec, mut environment) = handoff_fixture()?;
    let instance = InstanceId::new();
    let attempt = AttemptId::new();
    for (name, value) in [
        ("LANG", b"changed".as_slice()),
        ("UNBOUND", b"extra".as_slice()),
    ] {
        environment.insert_secret(name, value)?;
        let (mut sender, mut receiver) = UnixStream::pair()?;
        send_launch_environment(&mut sender, instance, attempt, &environment)?;
        sender.shutdown(Shutdown::Write)?;
        assert!(receive_launch_environment(&mut receiver, instance, attempt, &spec).is_err());
    }
    Ok(())
}

#[test]
fn test_malformed_or_extra_handoff_data_fails_without_echoing_values() -> testing::Result {
    use std::io::Write;
    let (spec, environment) = handoff_fixture()?;
    let instance = InstanceId::new();
    let attempt = AttemptId::new();
    let (mut sender, mut receiver) = UnixStream::pair()?;
    capsid_protocol::write_frame(
        &mut sender,
        &serde_json::json!({"version":"private-handoff-value"}),
    )?;
    sender.shutdown(Shutdown::Write)?;
    let error = receive_launch_environment(&mut receiver, instance, attempt, &spec)
        .err()
        .ok_or_else(|| io::Error::other("expected malformed handoff rejection"))?;
    assert!(!error.to_string().contains("private-handoff-value"));
    let (mut sender, mut receiver) = UnixStream::pair()?;
    send_launch_environment(&mut sender, instance, attempt, &environment)?;
    sender.write_all(b"unexpected")?;
    sender.shutdown(Shutdown::Write)?;
    assert!(receive_launch_environment(&mut receiver, instance, attempt, &spec).is_err());
    Ok(())
}

#[test]
fn test_remote_secret_envelope_is_bounded_and_matches_exact_launch_identity_and_environment()
-> testing::Result {
    let (spec, environment) = handoff_fixture()?;
    let instance = InstanceId::new();
    let attempt = AttemptId::new();
    let bytes = encode_launch_environment(instance, attempt, &environment)?;
    assert_eq!(
        decode_launch_environment(&bytes, instance, attempt, &spec)?.expose(),
        environment.expose()
    );
    assert!(decode_launch_environment(&bytes, InstanceId::new(), attempt, &spec).is_err());
    assert!(decode_launch_environment(&bytes, instance, AttemptId::new(), &spec).is_err());
    let mut other = spec.clone();
    other.environment.insert("LANG".into(), "changed".into());
    assert!(decode_launch_environment(&bytes, instance, attempt, &other).is_err());
    assert!(
        decode_launch_environment(
            &vec![b' '; capsid_protocol::MAX_FRAME_BYTES + 1],
            instance,
            attempt,
            &spec
        )
        .is_err()
    );
    let error =
        decode_launch_environment(br#"{"version":"private-value"}"#, instance, attempt, &spec)
            .err()
            .ok_or_else(|| io::Error::other("accepted invalid envelope"))?;
    assert!(!error.to_string().contains("private-value"));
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
