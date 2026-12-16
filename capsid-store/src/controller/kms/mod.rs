use capsid_database::{Resource, Result, StoreError, records};
use capsid_host::secret::{Context, Keyring, SealingKey, Value};
use capsid_kms::Scope;
use capsid_model::{
    KmsKeyId, ProjectId, Valid,
    kms::{Answer, KeySpec, KeyUpdate, KmsKey, MAX_KMS_KEYS, MAX_VERSIONS, Operation},
    time::UnixMillis,
};
use rusqlite::{Connection, params};
use uuid::Uuid;

use crate::{
    controller::{
        ControllerStore,
        keyring::{current_project_key, project_key},
    },
    scope::in_scope,
};

const BY_TARGET: &str = "SELECT record FROM kms_keys WHERE project = ?1 AND (id = ?2 OR name = ?2)";

const LIST: &str = concat!(
    "
    SELECT record FROM kms_keys
    WHERE ",
    in_scope!("?1"),
    "
    ORDER BY name"
);

const COUNT: &str = "SELECT COUNT(*) FROM kms_keys WHERE project = ?1";

const NAME_TAKEN: &str = "SELECT EXISTS(SELECT 1 FROM kms_keys WHERE project = ?1 AND name = ?2)";

const PUT: &str = "
    INSERT INTO kms_keys (id, project, name, record) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const REMOVE: &str = "DELETE FROM kms_keys WHERE id = ?1";

const VERSION: &str = "
    SELECT generation, envelope FROM kms_key_versions WHERE key = ?1 AND version = ?2";

const PUT_VERSION: &str = "
    INSERT INTO kms_key_versions (key, version, project, generation, envelope)
    VALUES (?1, ?2, ?3, ?4, ?5)
    ON CONFLICT(key, version) DO UPDATE SET
        generation = excluded.generation, envelope = excluded.envelope";

const DROP_VERSIONS_BELOW: &str = "DELETE FROM kms_key_versions WHERE key = ?1 AND version < ?2";

const REMOVE_VERSIONS: &str = "DELETE FROM kms_key_versions WHERE key = ?1";

const ROTATING: &str =
    "SELECT record FROM kms_keys WHERE json_extract(record, '$.rotate_every_ms') IS NOT NULL";

// Versions sealed under an older key of their project than its newest.
const STALE: &str = "
    SELECT key, version, project, generation, envelope FROM kms_key_versions v
    WHERE generation < (SELECT MAX(generation) FROM project_keys k WHERE k.project = v.project)
    LIMIT ?1";

pub(crate) const COUNT_STALE: &str = "
    SELECT COUNT(*) FROM kms_key_versions v
    WHERE generation < (SELECT MAX(generation) FROM project_keys k WHERE k.project = v.project)";

pub(crate) fn by_target(
    connection: &Connection,
    project: ProjectId,
    target: &str,
) -> Result<KmsKey> {
    records::get(connection, BY_TARGET, params![project, target])?
        .ok_or_else(|| StoreError::missing(Resource::KmsKey, target))
}

fn put(connection: &Connection, key: &KmsKey) -> Result<()> {
    records::execute(
        connection,
        PUT,
        params![key.id, key.project, key.name, records::encode(key)?],
    )?;
    Ok(())
}

fn context(key: &KmsKey, authority: Uuid, version: u32, generation: u64) -> Result<Context> {
    Ok(Context::kms_key(
        authority,
        key.project.as_uuid(),
        key.id.as_uuid(),
        u64::from(version),
        generation,
    )?)
}

// Makes new material for `version` and seals it under the project's newest
// data key.
fn add_version(
    connection: &Connection,
    root: &SealingKey,
    authority: Uuid,
    key: &KmsKey,
    version: u32,
) -> Result<()> {
    let material = capsid_kms::generate(key.key_type)?;
    let (generation, sealer) = current_project_key(connection, root, authority, key.project)?;
    let envelope = sealer.seal(context(key, authority, version, generation)?, &material)?;
    records::execute(
        connection,
        PUT_VERSION,
        params![key.id, version, key.project, generation, envelope],
    )?;
    Ok(())
}

fn open_version(
    connection: &Connection,
    root: &SealingKey,
    authority: Uuid,
    key: &KmsKey,
    version: u32,
) -> Result<Value> {
    if version < key.min_decrypt_version || version > key.version {
        return Err(StoreError::invalid(format!(
            "KMS key {} has no version {version}; it keeps versions {} to {}",
            key.name, key.min_decrypt_version, key.version
        )));
    }

    let (generation, envelope) =
        records::row(connection, VERSION, params![key.id, version], |row| {
            Ok((row.get::<_, u64>(0)?, row.get::<_, Vec<u8>>(1)?))
        })?
        .ok_or_else(|| StoreError::corrupt("a stored KMS key version is missing"))?;
    Ok(
        project_key(connection, root, authority, key.project, generation)?
            .open(context(key, authority, version, generation)?, &envelope)?,
    )
}

fn rotate(
    connection: &Connection,
    root: &SealingKey,
    authority: Uuid,
    mut key: KmsKey,
    now: UnixMillis,
) -> Result<KmsKey> {
    if key.version - key.min_decrypt_version + 1 >= MAX_VERSIONS {
        return Err(StoreError::conflict(format!(
            "KMS key {} keeps {MAX_VERSIONS} versions; raise its minimum decrypt version first",
            key.name
        )));
    }

    key.version += 1;
    key.rotated_at = now;
    add_version(connection, root, authority, &key, key.version)?;
    put(connection, &key)?;
    Ok(key)
}

// Moves a batch of versions to their project's newest data key, for the
// keyring's rewrap. Returns how many it moved.
pub(crate) fn rewrap(
    connection: &Connection,
    root: &SealingKey,
    authority: Uuid,
    batch: u32,
) -> Result<u64> {
    let stale: Vec<(KmsKeyId, u32, ProjectId, u64, Vec<u8>)> =
        records::rows(connection, STALE, [batch], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })?;
    let mut moved = 0;
    for (id, version, project, generation, envelope) in stale {
        let material = project_key(connection, root, authority, project, generation)?.open(
            Context::kms_key(
                authority,
                project.as_uuid(),
                id.as_uuid(),
                u64::from(version),
                generation,
            )?,
            &envelope,
        )?;
        let (newest, sealer) = current_project_key(connection, root, authority, project)?;
        let envelope = sealer.seal(
            Context::kms_key(
                authority,
                project.as_uuid(),
                id.as_uuid(),
                u64::from(version),
                newest,
            )?,
            material.expose(),
        )?;
        records::execute(
            connection,
            PUT_VERSION,
            params![id, version, project, newest, envelope],
        )?;
        moved += 1;
    }
    Ok(moved)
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
        let authority = self.authority_epoch()?.uuid();
        let tx = self.connection.write()?;
        if records::exists(&tx, NAME_TAKEN, params![project, spec.name])? {
            return Err(StoreError::conflict(format!(
                "KMS key {} exists already",
                spec.name
            )));
        }

        records::ensure_capacity(&tx, COUNT, [project], MAX_KMS_KEYS, || {
            StoreError::quota_exceeded(format!("a project has at most {MAX_KMS_KEYS} KMS keys"))
        })?;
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
        add_version(&tx, &root, authority, &key, 1)?;
        put(&tx, &key)?;
        tx.commit()?;
        Ok(key)
    }

    pub fn list_kms_keys(&self) -> Result<Vec<KmsKey>> {
        records::list(&self.connection, LIST, [self.scope.glob()])
    }

    pub fn kms_key(&self, target: &str) -> Result<KmsKey> {
        by_target(&self.connection, self.project(), target)
    }

    pub fn rotate_kms_key(
        &mut self,
        keyring: &Keyring,
        target: &str,
        now: UnixMillis,
    ) -> Result<KmsKey> {
        let root = keyring.root()?;
        let authority = self.authority_epoch()?.uuid();
        let project = self.project();
        let tx = self.connection.write()?;
        let key = by_target(&tx, project, target)?;
        let key = rotate(&tx, &root, authority, key, now)?;
        tx.commit()?;
        Ok(key)
    }

    // Raising the minimum deletes the versions below it.
    pub fn update_kms_key(&mut self, target: &str, update: Valid<KeyUpdate>) -> Result<KmsKey> {
        let update = update.into_inner();
        let project = self.project();
        let tx = self.connection.write()?;
        let mut key = by_target(&tx, project, target)?;
        if update.manual_rotation {
            key.rotate_every_ms = None;
        }

        if let Some(every) = update.rotate_every_ms {
            key.rotate_every_ms = Some(every);
        }

        if let Some(minimum) = update.min_decrypt_version {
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
            records::execute(&tx, DROP_VERSIONS_BELOW, params![key.id, minimum])?;
        }

        put(&tx, &key)?;
        tx.commit()?;
        Ok(key)
    }

    pub fn remove_kms_key(&mut self, target: &str) -> Result<KmsKey> {
        let project = self.project();
        let tx = self.connection.write()?;
        let key = by_target(&tx, project, target)?;
        records::execute(&tx, REMOVE_VERSIONS, [key.id])?;
        records::execute(&tx, REMOVE, [key.id])?;
        tx.commit()?;
        Ok(key)
    }

    // One operation with the key named `target` in the project, on the
    // leader; only results leave it.
    pub fn use_kms_key(
        &self,
        keyring: &Keyring,
        project: ProjectId,
        target: &str,
        operation: &Operation,
    ) -> Result<Answer> {
        let key = by_target(&self.connection, project, target)?;
        operation.check(key.key_type)?;
        let root = keyring.root()?;
        let authority = self.authority_epoch()?.uuid();
        let open = |version| open_version(&self.connection, &root, authority, &key, version);
        let scope = |context| Scope {
            project: key.project.as_uuid(),
            key: key.id.as_uuid(),
            context,
        };
        Ok(match operation {
            Operation::Encrypt { plaintext, context } => Answer::Ciphertext {
                ciphertext: capsid_kms::encrypt(
                    open(key.version)?.expose(),
                    key.version,
                    &scope(context),
                    plaintext,
                )?,
            },
            Operation::Decrypt {
                ciphertext,
                context,
            } => {
                let version = capsid_kms::version(ciphertext)?;
                Answer::Plaintext {
                    plaintext: capsid_kms::decrypt(
                        open(version)?.expose(),
                        &scope(context),
                        ciphertext,
                    )?
                    .to_vec(),
                }
            }
            Operation::Rewrap {
                ciphertext,
                context,
            } => {
                let version = capsid_kms::version(ciphertext)?;
                let plaintext =
                    capsid_kms::decrypt(open(version)?.expose(), &scope(context), ciphertext)?;
                Answer::Ciphertext {
                    ciphertext: capsid_kms::encrypt(
                        open(key.version)?.expose(),
                        key.version,
                        &scope(context),
                        &plaintext,
                    )?,
                }
            }
            Operation::DataKey { context } => {
                let plaintext = capsid_kms::data_key()?;
                Answer::DataKey {
                    ciphertext: capsid_kms::encrypt(
                        open(key.version)?.expose(),
                        key.version,
                        &scope(context),
                        &plaintext,
                    )?,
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
        let due: Vec<KmsKey> = records::list::<KmsKey>(&self.connection, ROTATING, [])?
            .into_iter()
            .filter(|key| key.rotation_due(now))
            .collect();
        if due.is_empty() {
            return Ok(0);
        }

        let root = keyring.root()?;
        let authority = self.authority_epoch()?.uuid();
        let tx = self.connection.write()?;
        let mut rotated = 0;
        for key in due {
            // A key at its version cap waits for its owner to raise the
            // minimum; the others still rotate.
            if key.version - key.min_decrypt_version + 1 >= MAX_VERSIONS {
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
