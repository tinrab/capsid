use capsid_database::{Resource, Result, StoreError, records};
use capsid_host::secret::{Context, Keyring, SealingKey};
use capsid_model::{
    AttemptId, CheckpointId, ProjectId,
    checkpoint::{Checkpoint, State},
};
use rusqlite::{Connection, params};
use uuid::Uuid;

use crate::controller::{
    ControllerStore,
    keyring::{current_project_key, project_key},
};

const BY_ID: &str = "SELECT record FROM checkpoints WHERE id = ?1";

const KEY: &str = "SELECT project, generation, envelope FROM checkpoint_keys WHERE checkpoint = ?1";

const PUT_KEY: &str = "
    INSERT INTO checkpoint_keys (checkpoint, project, generation, envelope)
    VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(checkpoint) DO UPDATE SET
        generation = excluded.generation, envelope = excluded.envelope";

const HAS_KEYRING: &str = "SELECT EXISTS(SELECT 1 FROM keyring_terms)";

// The generation of a key stored plain, by a cluster without a keyring.
const PLAIN: u64 = 0;

// A stored checkpoint key: its checkpoint, the project whose key sealed it,
// and that key's generation.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StoredKey {
    pub(crate) checkpoint: CheckpointId,

    pub(crate) project: ProjectId,

    pub(crate) generation: u64,
}

impl StoredKey {
    fn context(self, authority: Uuid) -> Result<Context> {
        Ok(Context::checkpoint_key(
            authority,
            self.project.as_uuid(),
            self.checkpoint.as_uuid(),
            self.generation,
        )?)
    }
}

fn stored(
    connection: &Connection,
    checkpoint: CheckpointId,
) -> Result<Option<(StoredKey, Vec<u8>)>> {
    records::row(connection, KEY, [checkpoint], |row| {
        Ok((
            StoredKey {
                checkpoint,
                project: row.get(0)?,
                generation: row.get(1)?,
            },
            row.get::<_, Vec<u8>>(2)?,
        ))
    })
}

// Opens a stored key; only a plain one opens without `root`.
pub(crate) fn open(
    connection: &Connection,
    root: Option<&SealingKey>,
    authority: Uuid,
    key: StoredKey,
    envelope: &[u8],
) -> Result<SealingKey> {
    if key.generation == PLAIN {
        return Ok(SealingKey::from_bytes(envelope)?);
    }

    let root = root.ok_or_else(|| StoreError::busy("the keyring is sealed; see capsid keyring"))?;
    Ok(
        project_key(connection, root, authority, key.project, key.generation)?
            .open_key(key.context(authority)?, envelope)?,
    )
}

// Seals `key` under the project's newest data key.
pub(crate) fn seal(
    connection: &Connection,
    root: &SealingKey,
    authority: Uuid,
    checkpoint: CheckpointId,
    project: ProjectId,
    key: &SealingKey,
) -> Result<()> {
    let (generation, sealer) = current_project_key(connection, root, authority, project)?;
    let stored = StoredKey {
        checkpoint,
        project,
        generation,
    };
    let envelope = sealer.seal_key(stored.context(authority)?, key)?;
    records::execute(
        connection,
        PUT_KEY,
        params![checkpoint, project, generation, envelope],
    )?;
    Ok(())
}

impl ControllerStore {
    // The key of a checkpoint, for the attempt that captures it while it is
    // being created or one that restores it. The capture's first ask makes
    // it; a cluster without a keyring stores it plain until it has one.
    pub fn checkpoint_key(
        &mut self,
        keyring: &Keyring,
        attempt: AttemptId,
        checkpoint: CheckpointId,
    ) -> Result<SealingKey> {
        let record: Checkpoint = records::get(&self.connection, BY_ID, [checkpoint])?
            .ok_or_else(|| StoreError::missing(Resource::Checkpoint, checkpoint.to_string()))?;
        let capturing = record.state == State::Creating && record.source_attempt == attempt;
        let restoring = record.restores.contains(&attempt)
            && !matches!(record.state, State::Deleting | State::Deleted);
        if !capturing && !restoring {
            return Err(StoreError::denied(
                "the attempt neither captures nor restores this checkpoint",
            ));
        }

        let authority = self.authority_epoch()?.uuid();
        let root = keyring.root().ok();
        if let Some((key, envelope)) = stored(&self.connection, checkpoint)? {
            return open(&self.connection, root.as_ref(), authority, key, &envelope);
        }

        if !capturing {
            return Err(StoreError::corrupt("the checkpoint has no key"));
        }

        let tx = self.connection.write()?;
        let key = SealingKey::random()?;
        if records::exists(&tx, HAS_KEYRING, [])? {
            seal(
                &tx,
                &keyring.root()?,
                authority,
                checkpoint,
                record.project,
                &key,
            )?;
        } else {
            records::execute(
                &tx,
                PUT_KEY,
                params![checkpoint, record.project, PLAIN, key.expose()],
            )?;
        }

        tx.commit()?;
        Ok(key)
    }
}
