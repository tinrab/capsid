use capsid_core::{testing::Result, units::DAY_MS};
use capsid_model::{
    RequestId,
    kms::{KeyType, KeyUpdate},
    project::CreateRequest,
};

use super::*;
use crate::{scope::Scope, testing};

const NOW: UnixMillis = UnixMillis::from_ms(1_000);

fn store() -> Result<(ControllerStore, Keyring, ProjectId)> {
    let mut store = testing::store()?;
    let keyring = testing::keyring(&mut store)?;
    let project = store
        .create_project(
            &CreateRequest {
                request_id: RequestId::new(),
                path: "acme".into(),
                kind: None,
                profile: None,
                labels: Default::default(),
            },
            NOW,
        )?
        .id;
    store.set_scope(Scope::Project(project));
    Ok((store, keyring, project))
}

fn create(
    store: &mut ControllerStore,
    keyring: &Keyring,
    name: &str,
    key_type: KeyType,
) -> Result<KmsKey> {
    Ok(store.create_kms_key(
        keyring,
        Valid::create(KeySpec {
            name: name.parse()?,
            key_type,
            rotate_every_ms: None,
        })?,
        NOW,
    )?)
}

fn encrypt(
    store: &ControllerStore,
    keyring: &Keyring,
    project: ProjectId,
    plaintext: &[u8],
) -> Result<String> {
    match store.use_kms_key(
        keyring,
        project,
        "orders",
        &Operation::Encrypt {
            plaintext: plaintext.to_vec(),
            context: Vec::new(),
        },
    )? {
        Answer::Ciphertext { ciphertext } => Ok(ciphertext),
        other => Err(format!("{other:?}").into()),
    }
}

fn decrypt(
    store: &ControllerStore,
    keyring: &Keyring,
    project: ProjectId,
    ciphertext: &str,
) -> Result<Vec<u8>> {
    match store.use_kms_key(
        keyring,
        project,
        "orders",
        &Operation::Decrypt {
            ciphertext: ciphertext.to_owned(),
            context: Vec::new(),
        },
    )? {
        Answer::Plaintext { plaintext } => Ok(plaintext),
        other => Err(format!("{other:?}").into()),
    }
}

fn minimum(version: u32) -> Result<Valid<KeyUpdate>> {
    Ok(Valid::create(KeyUpdate {
        min_decrypt_version: Some(version),
        ..KeyUpdate::default()
    })?)
}

#[test]
fn test_versions_decrypt_until_the_minimum_passes_them() -> Result {
    let (mut store, keyring, project) = store()?;
    create(&mut store, &keyring, "orders", KeyType::Aes256Gcm)?;
    let first = encrypt(&store, &keyring, project, b"card")?;
    assert!(first.starts_with("capsid:v1:"));
    assert!(
        create(&mut store, &keyring, "orders", KeyType::Aes256Gcm).is_err(),
        "the name is taken"
    );

    let rotated = store.rotate_kms_key(&keyring, "orders", NOW.after(DAY_MS))?;
    assert_eq!(rotated.version, 2);
    let second = encrypt(&store, &keyring, project, b"card")?;
    assert!(second.starts_with("capsid:v2:"));
    assert_eq!(decrypt(&store, &keyring, project, &first)?, b"card");

    let rewrapped = match store.use_kms_key(
        &keyring,
        project,
        "orders",
        &Operation::Rewrap {
            ciphertext: first.clone(),
            context: Vec::new(),
        },
    )? {
        Answer::Ciphertext { ciphertext } => ciphertext,
        other => return Err(format!("{other:?}").into()),
    };
    assert!(rewrapped.starts_with("capsid:v2:"));

    assert!(store.update_kms_key("orders", minimum(3)?).is_err());
    store.update_kms_key("orders", minimum(2)?)?;
    assert!(decrypt(&store, &keyring, project, &first).is_err());
    assert_eq!(decrypt(&store, &keyring, project, &rewrapped)?, b"card");
    assert!(store.update_kms_key("orders", minimum(1)?).is_err());
    assert_eq!(
        records::count(
            &store.connection,
            "SELECT COUNT(*) FROM kms_key_versions",
            []
        )?,
        1
    );
    Ok(())
}

#[test]
fn test_operations_fit_the_key_type_and_a_sealed_keyring_refuses() -> Result {
    let (mut store, keyring, project) = store()?;
    create(&mut store, &keyring, "orders", KeyType::Ed25519)?;
    let signature = match store.use_kms_key(
        &keyring,
        project,
        "orders",
        &Operation::Sign {
            message: b"hook".to_vec(),
        },
    )? {
        Answer::Signature { signature } => signature,
        other => return Err(format!("{other:?}").into()),
    };
    let verified = store.use_kms_key(
        &keyring,
        project,
        "orders",
        &Operation::Verify {
            message: b"hook".to_vec(),
            signature,
        },
    )?;
    assert_eq!(verified, Answer::Verified { valid: true });
    assert!(encrypt(&store, &keyring, project, b"card").is_err());
    assert!(matches!(
        store.use_kms_key(&keyring, project, "orders", &Operation::PublicKey)?,
        Answer::PublicKey { version: 1, .. }
    ));
    assert!(
        store
            .use_kms_key(
                &Keyring::default(),
                project,
                "orders",
                &Operation::PublicKey
            )
            .is_err()
    );
    assert!(
        store
            .use_kms_key(
                &keyring,
                ProjectId::DEFAULT,
                "orders",
                &Operation::PublicKey
            )
            .is_err(),
        "another project has no such key"
    );
    Ok(())
}

#[test]
fn test_a_project_key_rotation_moves_versions_and_keeps_them_opening() -> Result {
    let (mut store, keyring, project) = store()?;
    create(&mut store, &keyring, "orders", KeyType::Aes256Gcm)?;
    let ciphertext = encrypt(&store, &keyring, project, b"card")?;
    let root = keyring.root()?;
    store.rotate_project_key(&root, project)?;
    assert_eq!(store.keyring_status(&keyring)?.kms_versions_to_rewrap, 1);
    while store.rewrap_keyring(&root)? > 0 {}
    assert_eq!(store.keyring_status(&keyring)?.kms_versions_to_rewrap, 0);
    let generations: Vec<u64> = records::values(
        &store.connection,
        "SELECT DISTINCT generation FROM kms_key_versions",
        [],
    )?;
    assert_eq!(generations, [2]);
    assert_eq!(
        records::count(
            &store.connection,
            "SELECT COUNT(*) FROM project_keys WHERE project = ?1",
            [project]
        )?,
        1,
        "the older generation is dropped once nothing needs it"
    );
    assert_eq!(decrypt(&store, &keyring, project, &ciphertext)?, b"card");
    Ok(())
}

#[test]
fn test_keys_rotate_on_their_period_and_are_removed_with_their_versions() -> Result {
    let (mut store, keyring, _) = store()?;
    store.create_kms_key(
        &keyring,
        Valid::create(KeySpec {
            name: "orders".parse()?,
            key_type: KeyType::HmacSha256,
            rotate_every_ms: Some(DAY_MS),
        })?,
        NOW,
    )?;
    assert_eq!(
        store.rotate_due_kms_keys(&keyring, NOW.after(DAY_MS - 1))?,
        0
    );
    assert_eq!(store.rotate_due_kms_keys(&keyring, NOW.after(DAY_MS))?, 1);
    assert_eq!(store.kms_key("orders")?.version, 2);

    store.update_kms_key(
        "orders",
        Valid::create(KeyUpdate {
            manual_rotation: true,
            ..KeyUpdate::default()
        })?,
    )?;
    assert_eq!(
        store.rotate_due_kms_keys(&keyring, NOW.after(9 * DAY_MS))?,
        0
    );

    store.remove_kms_key("orders")?;
    assert!(store.kms_key("orders").is_err());
    assert_eq!(
        records::count(
            &store.connection,
            "SELECT COUNT(*) FROM kms_key_versions",
            []
        )?,
        0
    );
    Ok(())
}
