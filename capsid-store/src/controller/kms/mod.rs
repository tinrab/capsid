use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_host::secret::{Context, Keyring, SealingKey, Value};
use capsid_model::{
    AuthorityEpoch, KmsKeyId, RequestId, Valid,
    kms::{Answer, KeySpec, KeyUpdate, KmsKey, MAX_KMS_KEYS, MAX_VERSIONS, Operation},
    time::UnixMillis,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use crate::{
    controller::{
        ControllerStore,
        keyring::{SealedKeys, Slot, sealed_keys},
        projects::quota,
    },
    named,
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

const LIST_KMS_KEYS: &str = concat!(
    "
    SELECT record FROM kms_keys
    WHERE ",
    in_scope!("?1"),
    "
    ORDER BY name"
);

const COUNT_KMS_KEYS: &str = "SELECT COUNT(*) FROM kms_keys WHERE project = ?1";

const INSERT_KMS_KEY: &str =
    "INSERT INTO kms_keys (id, project, name, record) VALUES (?1, ?2, ?3, ?4)";

const UPDATE_KMS_KEY: &str = "UPDATE kms_keys SET record = ?2 WHERE id = ?1";

const DELETE_KMS_KEY: &str = "DELETE FROM kms_keys WHERE id = ?1";

pub(crate) const KMS_KEY_VERSIONS: SealedKeys<KmsKeyId> = sealed_keys!(
    "kms_key_versions",
    "key",
    "version",
    |authority, slot, generation| {
        Context::kms_key(authority, slot.project, slot.id, slot.version, generation)
    }
);

const DELETE_VERSIONS_BELOW: &str = "DELETE FROM kms_key_versions WHERE key = ?1 AND version < ?2";

const LIST_ROTATING_KMS_KEYS: &str =
    "SELECT record FROM kms_keys WHERE json_extract(record, '$.rotate_every_ms') IS NOT NULL";

named::named!(KmsKey {
    id: KmsKeyId,
    resource: KmsKey,
    table: "kms_keys"
});

// Rotating again adds another version, so a retry answers with the key that
// the first try rotated.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Rotation {
    target: String,

    key: KmsKeyId,
}

fn insert(connection: &Connection, key: &KmsKey) -> Result<()> {
    records::execute(
        connection,
        INSERT_KMS_KEY,
        params![key.id, key.project, key.name, records::encode(key)?],
    )?;
    Ok(())
}

fn update(connection: &Connection, key: &KmsKey) -> Result<()> {
    records::update(
        connection,
        UPDATE_KMS_KEY,
        params![key.id, records::encode(key)?],
        Resource::KmsKey,
        &key.name,
    )
}

// Makes new material for `version` and seals it under the project's newest
// data key.
fn add_version(
    connection: &Connection,
    root: &SealingKey,
    authority: AuthorityEpoch,
    key: &KmsKey,
    version: u32,
) -> Result<()> {
    let material = capsid_kms::generate(key.key_type)?;
    KMS_KEY_VERSIONS.insert(
        connection,
        Some(root),
        authority,
        Slot {
            id: key.id,
            version: u64::from(version),
            project: key.project,
        },
        &material,
    )
}

fn open_version(
    connection: &Connection,
    root: &SealingKey,
    authority: AuthorityEpoch,
    key: &KmsKey,
    version: u32,
) -> Result<Value> {
    if version < key.min_decrypt_version || version > key.version {
        return Err(StoreError::invalid(format!(
            "KMS key {} has no version {version}; it keeps versions {} to {}",
            key.name, key.min_decrypt_version, key.version
        )));
    }

    KMS_KEY_VERSIONS
        .get(
            connection,
            Some(root),
            authority,
            key.id,
            u64::from(version),
        )?
        .map(|(_, material)| material)
        .ok_or_else(|| StoreError::corrupt("a stored KMS key version is missing"))
}

fn rotate(
    connection: &Connection,
    root: &SealingKey,
    authority: AuthorityEpoch,
    mut key: KmsKey,
    now: UnixMillis,
) -> Result<KmsKey> {
    if key.at_version_cap() {
        return Err(StoreError::conflict(format!(
            "KMS key {} keeps {MAX_VERSIONS} versions; raise its minimum decrypt version first",
            key.name
        )));
    }

    key.version += 1;
    key.rotated_at = now;
    add_version(connection, root, authority, &key, key.version)?;
    update(connection, &key)?;
    Ok(key)
}

impl ControllerStore {
    pub fn create_kms_key(
        &mut self,
        keyring: &Keyring,
        spec: Valid<KeySpec>,
        now: UnixMillis,
    ) -> Result<KmsKey> {
        let spec = spec.into_inner();
        let project = self.project();
        let root = keyring.root()?;
        let authority = self.authority_epoch();
        let tx = self.connection.write()?;
        named::ensure_free::<KmsKey>(&tx, project, spec.name.as_str())?;
        quota::admit_counted(
            &tx,
            self.home,
            project,
            COUNT_KMS_KEYS,
            MAX_KMS_KEYS,
            "KMS keys",
        )?;
        let key = KmsKey {
            id: KmsKeyId::new(),
            project,
            name: spec.name,
            key_type: spec.key_type,
            version: 1,
            min_decrypt_version: 1,
            rotate_every_ms: spec.rotate_every_ms,
            created_at: now,
            rotated_at: now,
        };
        insert(&tx, &key)?;
        add_version(&tx, &root, authority, &key, 1)?;
        tx.commit()?;
        Ok(key)
    }

    pub fn list_kms_keys(&self) -> Result<Vec<KmsKey>> {
        records::list(&self.connection, LIST_KMS_KEYS, [self.scope.glob()])
    }

    pub fn find_kms_key(&self, target: impl Into<Target<KmsKeyId>>) -> Result<KmsKey> {
        named::find_named(&self.connection, self.scope, target)
    }

    pub fn rotate_kms_key(
        &mut self,
        keyring: &Keyring,
        target: impl Into<Target<KmsKeyId>>,
        request: RequestId,
        now: UnixMillis,
    ) -> Result<KmsKey> {
        let target = target.into();
        let root = keyring.root()?;
        let authority = self.authority_epoch();
        let tx = self.connection.write()?;
        let rotated = receipts::replay(
            &tx,
            self.scope,
            RequestKind::KmsKey,
            request,
            |old: Rotation| target.matches(&old.key, &old.target).then_some(old.key),
        )?;
        if let Some(key) = rotated {
            return named::find_id(&tx, &key);
        }

        let key: KmsKey = named::find_named(&tx, self.scope, &target)?;
        let key = rotate(&tx, &root, authority, key, now)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::KmsKey,
            request,
            &Rotation {
                target: target.to_string(),
                key: key.id,
            },
            now,
        )?;
        tx.commit()?;
        Ok(key)
    }

    // Raising the minimum deletes the versions below it.
    pub fn update_kms_key(
        &mut self,
        target: impl Into<Target<KmsKeyId>>,
        change: Valid<KeyUpdate>,
    ) -> Result<KmsKey> {
        let change = change.into_inner();
        let tx = self.connection.write()?;
        let mut key: KmsKey = named::find_named(&tx, self.scope, target)?;
        if change.manual_rotation {
            key.rotate_every_ms = None;
        }

        if let Some(every) = change.rotate_every_ms {
            key.rotate_every_ms = Some(every);
        }

        if let Some(minimum) = change.min_decrypt_version {
            if minimum > key.version {
                return Err(StoreError::invalid(format!(
                    "KMS key {} has no version {minimum} yet; its newest is {}",
                    key.name, key.version
                )));
            }

            if minimum < key.min_decrypt_version {
                return Err(StoreError::invalid(format!(
                    "the versions of KMS key {} below {} are deleted",
                    key.name, key.min_decrypt_version
                )));
            }

            key.min_decrypt_version = minimum;
            records::execute(&tx, DELETE_VERSIONS_BELOW, params![key.id, minimum])?;
        }

        update(&tx, &key)?;
        tx.commit()?;
        Ok(key)
    }

    pub fn remove_kms_key(&mut self, target: impl Into<Target<KmsKeyId>>) -> Result<KmsKey> {
        let tx = self.connection.write()?;
        let key: KmsKey = named::find_named(&tx, self.scope, target)?;
        KMS_KEY_VERSIONS.delete(&tx, key.id)?;
        records::execute(&tx, DELETE_KMS_KEY, [key.id])?;
        tx.commit()?;
        Ok(key)
    }

    // One operation with a key in `scope`, on the leader; only results leave
    // it.
    pub fn use_kms_key(
        &self,
        keyring: &Keyring,
        scope: Scope,
        target: impl Into<Target<KmsKeyId>>,
        operation: &Valid<Operation>,
    ) -> Result<Answer> {
        let tx = self.connection.snapshot()?;
        let key: KmsKey = named::find_named(&tx, scope, target)?;
        operation.check(key.key_type)?;
        let root = keyring.root()?;
        let authority = self.authority_epoch();
        let open = |version| open_version(&tx, &root, authority, &key, version);
        let seal = |context: &[u8], plaintext: &[u8]| -> Result<String> {
            let scope = capsid_kms::Scope {
                project: key.project,
                key: key.id,
                context,
            };
            Ok(capsid_kms::encrypt(
                open(key.version)?.expose(),
                key.version,
                &scope,
                plaintext,
            )?)
        };
        let unseal = |context: &[u8], ciphertext: &str| -> Result<Zeroizing<Vec<u8>>> {
            let scope = capsid_kms::Scope {
                project: key.project,
                key: key.id,
                context,
            };
            let version = capsid_kms::version(ciphertext)?;
            Ok(capsid_kms::decrypt(
                open(version)?.expose(),
                &scope,
                ciphertext,
            )?)
        };
        Ok(match &**operation {
            Operation::Encrypt { plaintext, context } => Answer::Ciphertext {
                ciphertext: seal(context, plaintext)?,
            },
            Operation::Decrypt {
                ciphertext,
                context,
            } => Answer::Plaintext {
                plaintext: unseal(context, ciphertext)?.to_vec(),
            },
            Operation::Rewrap {
                ciphertext,
                context,
            } => Answer::Ciphertext {
                ciphertext: seal(context, &unseal(context, ciphertext)?)?,
            },
            Operation::DataKey { context } => {
                let plaintext = capsid_kms::data_key()?;
                Answer::DataKey {
                    ciphertext: seal(context, &plaintext)?,
                    plaintext: plaintext.to_vec(),
                }
            }
            Operation::Sign { message } => Answer::Signature {
                signature: capsid_kms::sign(
                    key.key_type,
                    open(key.version)?.expose(),
                    key.version,
                    message,
                )?,
            },
            Operation::Verify { message, signature } => {
                let version = capsid_kms::version(signature)?;
                Answer::Verified {
                    valid: capsid_kms::verify(
                        key.key_type,
                        open(version)?.expose(),
                        signature,
                        message,
                    )?,
                }
            }
            Operation::PublicKey => Answer::PublicKey {
                public_key: capsid_kms::public_key(key.key_type, open(key.version)?.expose())?,
                version: key.version,
            },
        })
    }

    // Rotates the keys whose period has passed. Returns how many it rotated.
    pub fn rotate_due_kms_keys(&mut self, keyring: &Keyring, now: UnixMillis) -> Result<u64> {
        let due: Vec<KmsKey> =
            records::list::<KmsKey>(&self.connection, LIST_ROTATING_KMS_KEYS, [])?
                .into_iter()
                .filter(|key| key.rotation_due(now))
                .collect();
        if due.is_empty() {
            return Ok(0);
        }

        let root = keyring.root()?;
        let authority = self.authority_epoch();
        let tx = self.connection.write()?;
        let mut rotated = 0;
        for key in due {
            // A key at its version cap waits for its owner to raise the
            // minimum; the others still rotate.
            if key.at_version_cap() {
                continue;
            }

            rotate(&tx, &root, authority, key, now)?;
            rotated += 1;
        }

        tx.commit()?;
        Ok(rotated)
    }
}

#[cfg(test)]
mod tests;
