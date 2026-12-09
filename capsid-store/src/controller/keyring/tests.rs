use capsid_core::testing::Result;
use capsid_host::secret::{Keyring, combine};
use capsid_model::{RequestId, SecretReference, project::CreateRequest};

use super::*;
use crate::{scope::Scope, testing};

const NOW: UnixMillis = UnixMillis::from_ms(10);

fn team(store: &mut ControllerStore, name: &str) -> Result<ProjectId> {
    let request = CreateRequest {
        request_id: RequestId::new(),
        path: name.into(),
        kind: None,
        profile: None,
        labels: Default::default(),
    };
    Ok(store.create_project(&request, NOW)?.id)
}

fn put(
    store: &mut ControllerStore,
    keyring: &Keyring,
    project: ProjectId,
    name: &str,
    value: &[u8],
) -> Result<SecretReference> {
    store.set_scope(Scope::Project(project));
    let reference = store
        .put_secret(
            RequestId::new(),
            keyring,
            name,
            None,
            value,
            UnixMillis::now(),
        )?
        .reference;
    store.set_scope(Scope::All);
    Ok(reference)
}

fn count(store: &ControllerStore, sql: &str) -> Result<u64> {
    Ok(records::count(&store.connection, sql, [])?)
}

#[test]
fn test_a_seal_file_creates_and_reopens_the_keyring_and_another_file_does_not() -> Result {
    let mut store = testing::store()?;
    let (file, other, root) = (
        SealingKey::random()?,
        SealingKey::random()?,
        SealingKey::random()?,
    );
    assert!(!store.keyring_initialized()?);
    assert_eq!(
        store
            .open_file_seal(&file)?
            .map(|key| key.expose().to_vec()),
        None
    );
    assert!(
        store
            .create_keyring(&root, &NewSeal::File(&file), NOW)?
            .is_empty()
    );
    assert!(store.keyring_initialized()?);
    let opened = store.open_file_seal(&file)?.ok_or("no file seal")?;
    assert_eq!(opened.expose(), root.expose());
    assert!(store.open_file_seal(&other).is_err());
    assert!(store.verify_root(&other).is_err());
    assert!(
        store
            .create_keyring(&SealingKey::random()?, &NewSeal::File(&file), NOW)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_shamir_shares_rebuild_the_root_and_the_last_seal_stays() -> Result {
    let mut store = testing::store()?;
    let (file, root) = (SealingKey::random()?, SealingKey::random()?);
    store.create_keyring(&root, &NewSeal::File(&file), NOW)?;
    assert!(store.remove_seal(SealKind::File).is_err());
    assert!(store.remove_seal(SealKind::Shamir).is_err());
    let shares = store.add_seal(
        &root,
        &NewSeal::Shamir {
            shares: 5,
            threshold: 3,
        },
        NOW,
    )?;
    assert_eq!(shares.len(), 5);
    assert_eq!(store.shamir_threshold()?, Some(3));
    let rebuilt = SealingKey::from_bytes(&combine(&shares[1..4])?)?;
    store.verify_root(&rebuilt)?;
    assert!(
        store
            .add_seal(&SealingKey::random()?, &NewSeal::File(&file), NOW)
            .is_err()
    );
    store.remove_seal(SealKind::File)?;
    assert!(store.open_file_seal(&file)?.is_none());
    assert!(store.remove_seal(SealKind::Shamir).is_err());
    let status = store.keyring_status(&Keyring::unsealed(root))?;
    assert_eq!(status.seals.len(), 1);
    assert_eq!(status.seals[0].threshold, Some(3));
    Ok(())
}

#[test]
fn test_rotation_and_rewrap_move_every_key_and_value_forward() -> Result {
    let mut store = testing::store()?;
    let root = SealingKey::random()?;
    store.create_keyring(
        &root,
        &NewSeal::Shamir {
            shares: 1,
            threshold: 1,
        },
        NOW,
    )?;
    let keyring = Keyring::unsealed(root.clone());
    let acme = team(&mut store, "acme")?;
    let first = put(
        &mut store,
        &keyring,
        ProjectId::DEFAULT,
        "first",
        b"default-value",
    )?;
    let second = put(&mut store, &keyring, acme, "second", b"acme-value")?;
    assert_eq!(count(&store, "SELECT COUNT(*) FROM project_keys")?, 2);
    assert_eq!(store.rewrap_keyring(&root)?, 0);

    assert_eq!(store.rotate_keyring(&root, NOW)?, 2);
    assert_eq!(store.rewrap_keyring(&root)?, 2);
    assert_eq!(
        count(&store, "SELECT COUNT(*) FROM project_keys WHERE term = 2")?,
        2
    );
    assert_eq!(count(&store, "SELECT COUNT(*) FROM keyring_terms")?, 1);

    assert_eq!(store.rotate_project_key(&root, acme)?, 2);
    assert_eq!(store.keyring_status(&keyring)?.values_to_rewrap, 1);
    assert_eq!(store.rewrap_keyring(&root)?, 1);
    assert_eq!(store.keyring_status(&keyring)?.values_to_rewrap, 0);
    assert_eq!(
        count(&store, "SELECT COUNT(*) FROM project_keys")?,
        2,
        "the replaced generation is dropped"
    );
    assert_eq!(store.rewrap_keyring(&root)?, 0);

    for (reference, value) in [
        (first, b"default-value".as_slice()),
        (second, b"acme-value"),
    ] {
        assert_eq!(
            store
                .resolve_secret(&keyring, Scope::All, reference)?
                .expose(),
            value
        );
    }
    let later = put(&mut store, &keyring, acme, "later", b"later-value")?;
    assert_eq!(
        store.resolve_secret(&keyring, Scope::All, later)?.expose(),
        b"later-value"
    );
    Ok(())
}

#[test]
fn test_a_project_key_opens_only_its_own_projects_values() -> Result {
    let mut store = testing::store()?;
    let root = SealingKey::random()?;
    store.create_keyring(
        &root,
        &NewSeal::Shamir {
            shares: 1,
            threshold: 1,
        },
        NOW,
    )?;
    let keyring = Keyring::unsealed(root);
    let acme = team(&mut store, "acme")?;
    put(
        &mut store,
        &keyring,
        ProjectId::DEFAULT,
        "credential",
        b"default-value",
    )?;
    let reference = put(&mut store, &keyring, acme, "credential", b"acme-value")?;
    // Moving a value's row to another project leaves it sealed under the
    // first project's key, which the other project's key does not open.
    let tx = store.connection.write()?;
    tx.execute(
        "DELETE FROM managed_secret_revisions WHERE secret IN
            (SELECT id FROM managed_secrets WHERE project = ?1)",
        [ProjectId::DEFAULT],
    )?;
    tx.execute(
        "DELETE FROM managed_secrets WHERE project = ?1",
        [ProjectId::DEFAULT],
    )?;
    tx.execute(
        "UPDATE managed_secrets SET project = ?1 WHERE id = ?2",
        params![ProjectId::DEFAULT, reference.id.to_string()],
    )?;
    tx.commit()?;
    assert!(
        store
            .resolve_secret(&keyring, Scope::All, reference)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_a_sealed_keyring_and_a_missing_keyring_refuse_secrets() -> Result {
    let mut store = testing::store()?;
    assert!(
        store
            .put_secret(
                RequestId::new(),
                &Keyring::default(),
                "credential",
                None,
                b"value",
                UnixMillis::now()
            )
            .is_err()
    );
    let unsealed = Keyring::unsealed(SealingKey::random()?);
    assert!(
        store
            .put_secret(
                RequestId::new(),
                &unsealed,
                "credential",
                None,
                b"value",
                UnixMillis::now()
            )
            .is_err()
    );
    assert_eq!(store.get_secret("credential")?, None);
    Ok(())
}
