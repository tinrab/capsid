use super::*;
use std::num::NonZeroU64;
use std::{
    fs,
    os::unix::fs::{OpenOptionsExt, PermissionsExt, symlink},
};

fn context() -> io::Result<Context> {
    Context::new(Uuid::from_u128(1), Uuid::from_u128(2), 1)
}

fn key() -> io::Result<HostKey> {
    HostKey::from_bytes(&[7; 32])
}

fn key_file() -> io::Result<(tempfile::TempDir, std::path::PathBuf)> {
    let directory = tempfile::Builder::new()
        .prefix("cell-secret-test-")
        .tempdir()?;
    let path = directory.path().join("host.key");
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)?;
    std::io::Write::write_all(&mut file, &[7; 32])?;
    Ok((directory, path))
}

#[test]
fn loaded_key_decrypts_after_independent_reload() -> io::Result<()> {
    let (_directory, path) = key_file()?;
    let envelope = HostKey::load(&path)?.seal(context()?, b"database-password")?;
    assert_eq!(
        HostKey::load(&path)?.open(context()?, &envelope)?.expose(),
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
fn every_changed_envelope_byte_is_rejected() -> io::Result<()> {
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
fn authority_secret_and_revision_are_authenticated_independently() -> io::Result<()> {
    let key = key()?;
    let envelope = key.seal(context()?, b"credential")?;
    for changed in [
        Context::new(Uuid::from_u128(3), Uuid::from_u128(2), 1)?,
        Context::new(Uuid::from_u128(1), Uuid::from_u128(3), 1)?,
        Context::new(Uuid::from_u128(1), Uuid::from_u128(2), 2)?,
    ] {
        assert!(key.open(changed, &envelope).is_err());
    }
    Ok(())
}

#[test]
fn different_key_cannot_decrypt_and_error_contains_no_value() -> io::Result<()> {
    let envelope = key()?.seal(context()?, b"sensitive-value")?;
    let error = HostKey::from_bytes(&[8; 32])?
        .open(context()?, &envelope)
        .err()
        .ok_or_else(|| io::Error::other("expected authentication rejection"))?;
    assert_eq!(error.to_string(), "secret authentication failed");
    Ok(())
}

#[test]
fn repeated_sealing_uses_distinct_nonces() -> io::Result<()> {
    let key = key()?;
    let mut nonces = std::collections::HashSet::new();
    for _ in 0..128 {
        let envelope = key.seal(context()?, b"same plaintext")?;
        assert!(nonces.insert(envelope[8..20].to_vec()));
        assert_eq!(key.open(context()?, &envelope)?.expose(), b"same plaintext");
    }
    Ok(())
}

#[test]
fn empty_and_maximum_binary_values_round_trip_and_oversize_is_rejected() -> io::Result<()> {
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
fn zero_context_identities_and_revision_are_rejected() -> io::Result<()> {
    assert!(Context::new(Uuid::nil(), Uuid::from_u128(2), 1).is_err());
    assert!(Context::new(Uuid::from_u128(1), Uuid::nil(), 1).is_err());
    assert!(Context::new(Uuid::from_u128(1), Uuid::from_u128(2), 0).is_err());
    Ok(())
}

#[test]
fn debug_output_redacts_key_and_plaintext() -> io::Result<()> {
    let key = key()?;
    let envelope = key.seal(context()?, b"do-not-log")?;
    assert_eq!(format!("{key:?}"), "HostKey([redacted])");
    assert_eq!(
        format!("{:?}", key.open(context()?, &envelope)?),
        "SecretValue([redacted])"
    );
    Ok(())
}

#[test]
fn insecure_permissions_and_writable_parent_are_rejected() -> io::Result<()> {
    let (directory, path) = key_file()?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o640))?;
    assert!(HostKey::load(&path).is_err());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o770))?;
    assert!(HostKey::load(&path).is_err());
    Ok(())
}

#[test]
fn file_links_and_parent_symlinks_are_rejected() -> io::Result<()> {
    let (directory, path) = key_file()?;
    let alias = directory.path().join("alias");
    symlink(&path, &alias)?;
    assert!(HostKey::load(&alias).is_err());
    fs::remove_file(&alias)?;
    fs::hard_link(&path, &alias)?;
    assert!(HostKey::load(&path).is_err());
    fs::remove_file(&alias)?;
    symlink(directory.path(), &alias)?;
    assert!(HostKey::load(&alias.join("host.key")).is_err());
    Ok(())
}

#[test]
fn missing_truncated_and_oversize_keys_are_never_replaced() -> io::Result<()> {
    let (_directory, path) = key_file()?;
    for bytes in [vec![], vec![7; 31], vec![7; 33]] {
        fs::write(&path, &bytes)?;
        assert!(HostKey::load(&path).is_err());
        assert_eq!(fs::read(&path)?, bytes);
    }
    fs::remove_file(&path)?;
    assert!(HostKey::load(&path).is_err());
    assert!(!path.exists());
    Ok(())
}

#[test]
fn special_file_is_rejected_without_waiting_for_a_writer() -> io::Result<()> {
    let (_directory, path) = key_file()?;
    fs::remove_file(&path)?;
    rustix::fs::mknodat(
        rustix::fs::CWD,
        &path,
        rustix::fs::FileType::Fifo,
        rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
        0,
    )?;
    assert!(HostKey::load(&path).is_err());
    Ok(())
}

#[test]
fn explicit_key_creation_is_private_random_and_never_replaces_existing_paths() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let first = root.path().join("first.key");
    let second = root.path().join("second.key");
    HostKey::create(&first)?;
    let bytes = fs::read(&first)?;
    assert_eq!(bytes.len(), 32);
    assert_eq!(fs::metadata(&first)?.permissions().mode() & 0o777, 0o600);
    assert!(HostKey::create(&first).is_err());
    assert_eq!(fs::read(&first)?, bytes);
    HostKey::create(&second)?;
    assert_ne!(bytes, fs::read(&second)?);
    let envelope = HostKey::load(&first)?.seal(context()?, b"value")?;
    assert!(HostKey::load(&second)?.open(context()?, &envelope).is_err());
    let alias = root.path().join("alias");
    symlink(&first, &alias)?;
    assert!(HostKey::create(&alias).is_err());
    assert_eq!(fs::read(&first)?, bytes);
    assert_eq!(fs::read_dir(root.path())?.count(), 3);
    Ok(())
}

#[test]
fn reference_text_round_trips_and_rejects_invalid_or_unsupported_selections() -> io::Result<()> {
    let reference = Reference {
        id: Uuid::from_u128(4),
        revision: NonZeroU64::MIN,
    };
    assert_eq!(reference.to_string().parse::<Reference>()?, reference);
    for value in [
        "",
        "password",
        "00000000-0000-0000-0000-000000000004:0",
        "00000000-0000-0000-0000-000000000000:1",
        "00000000-0000-0000-0000-000000000004:9223372036854775808",
    ] {
        assert!(value.parse::<Reference>().is_err());
    }
    Ok(())
}

#[test]
fn input_preserves_binary_bytes_and_rejects_excess_data() -> io::Result<()> {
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

fn handoff_fixture() -> io::Result<(crate::domain::InstanceSpec, LaunchEnvironment)> {
    let mut spec: crate::domain::InstanceSpec = serde_json::from_value(serde_json::json!({
        "name":"bound", "image":"a".repeat(64), "argv":["/bin/true"], "env":{"LANG":"C"},
        "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))
    .map_err(io::Error::other)?;
    spec.secret_environment.insert(
        "TOKEN".into(),
        Reference {
            id: Uuid::new_v4(),
            revision: NonZeroU64::MIN,
        },
    );
    let mut environment = LaunchEnvironment::new(&spec.env);
    environment.insert_secret("TOKEN", b"private-handoff-value")?;
    Ok((spec, environment))
}

#[test]
fn inherited_socket_handoff_preserves_exact_values_and_scope() -> io::Result<()> {
    let (spec, environment) = handoff_fixture()?;
    let instance = crate::domain::InstanceId::new();
    let attempt = crate::domain::AttemptId::new();
    let (mut sender, mut receiver) = std::os::unix::net::UnixStream::pair()?;
    send_launch_environment(&mut sender, instance, attempt, &environment)?;
    sender.shutdown(std::net::Shutdown::Write)?;
    let received = receive_launch_environment(&mut receiver, instance, attempt, &spec)?;
    assert_eq!(received.expose(), environment.expose());
    assert_eq!(spec.env.len(), 1);
    assert!(
        !serde_json::to_string(&spec)
            .map_err(io::Error::other)?
            .contains("private-handoff-value")
    );
    Ok(())
}

#[test]
fn inherited_handoff_rejects_wrong_attempt_or_instance() -> io::Result<()> {
    let (spec, environment) = handoff_fixture()?;
    let instance = crate::domain::InstanceId::new();
    let attempt = crate::domain::AttemptId::new();
    for (sent_instance, sent_attempt) in [
        (instance, crate::domain::AttemptId::new()),
        (crate::domain::InstanceId::new(), attempt),
    ] {
        let (mut sender, mut receiver) = std::os::unix::net::UnixStream::pair()?;
        send_launch_environment(&mut sender, sent_instance, sent_attempt, &environment)?;
        sender.shutdown(std::net::Shutdown::Write)?;
        assert!(receive_launch_environment(&mut receiver, instance, attempt, &spec).is_err());
    }
    Ok(())
}

#[test]
fn inherited_handoff_cannot_change_ordinary_values_or_add_unbound_names() -> io::Result<()> {
    let (spec, mut environment) = handoff_fixture()?;
    let instance = crate::domain::InstanceId::new();
    let attempt = crate::domain::AttemptId::new();
    for (name, value) in [
        ("LANG", b"changed".as_slice()),
        ("UNBOUND", b"extra".as_slice()),
    ] {
        environment.insert_secret(name, value)?;
        let (mut sender, mut receiver) = std::os::unix::net::UnixStream::pair()?;
        send_launch_environment(&mut sender, instance, attempt, &environment)?;
        sender.shutdown(std::net::Shutdown::Write)?;
        assert!(receive_launch_environment(&mut receiver, instance, attempt, &spec).is_err());
    }
    Ok(())
}

#[test]
fn malformed_or_extra_handoff_data_fails_without_echoing_values() -> io::Result<()> {
    use std::io::Write;
    let (spec, environment) = handoff_fixture()?;
    let instance = crate::domain::InstanceId::new();
    let attempt = crate::domain::AttemptId::new();
    let (mut sender, mut receiver) = std::os::unix::net::UnixStream::pair()?;
    cell_protocol::write_frame(
        &mut sender,
        &serde_json::json!({"version":"private-handoff-value"}),
    )?;
    sender.shutdown(std::net::Shutdown::Write)?;
    let error = receive_launch_environment(&mut receiver, instance, attempt, &spec)
        .err()
        .ok_or_else(|| io::Error::other("expected malformed handoff rejection"))?;
    assert!(!error.to_string().contains("private-handoff-value"));
    let (mut sender, mut receiver) = std::os::unix::net::UnixStream::pair()?;
    send_launch_environment(&mut sender, instance, attempt, &environment)?;
    sender.write_all(b"unexpected")?;
    sender.shutdown(std::net::Shutdown::Write)?;
    assert!(receive_launch_environment(&mut receiver, instance, attempt, &spec).is_err());
    Ok(())
}

#[test]
fn remote_secret_envelope_is_bounded_and_matches_exact_launch_identity_and_environment()
-> io::Result<()> {
    let (spec, environment) = handoff_fixture()?;
    let instance = crate::domain::InstanceId::new();
    let attempt = crate::domain::AttemptId::new();
    let bytes = encode_launch_environment(instance, attempt, &environment)?;
    assert_eq!(
        decode_launch_environment(&bytes, instance, attempt, &spec)?.expose(),
        environment.expose()
    );
    assert!(
        decode_launch_environment(&bytes, crate::domain::InstanceId::new(), attempt, &spec)
            .is_err()
    );
    assert!(
        decode_launch_environment(&bytes, instance, crate::domain::AttemptId::new(), &spec)
            .is_err()
    );
    let mut other = spec.clone();
    other.env.insert("LANG".into(), "changed".into());
    assert!(decode_launch_environment(&bytes, instance, attempt, &other).is_err());
    assert!(
        decode_launch_environment(
            &vec![b' '; cell_protocol::MAX_FRAME_BYTES + 1],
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
