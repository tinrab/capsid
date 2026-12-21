use capsid_database::{Result, StoreError, records};
use capsid_host::secret::{Context, Keyring, SealingKey};
use capsid_model::{
    CheckpointId, InstanceId, NodeId, ProjectId, Runtime, VolumeId, VolumeKeyId,
    volume::{Source, Volume},
};
use rusqlite::{Connection, params};
use uuid::Uuid;

use crate::controller::{
    ControllerStore, instances,
    keyring::{current_project_key, project_key},
};

const KEY: &str = "SELECT project, generation, envelope FROM volume_keys WHERE id = ?1";

const PUT_KEY: &str = "
    INSERT INTO volume_keys (id, project, generation, envelope)
    VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(id) DO UPDATE SET
        project = excluded.project, generation = excluded.generation,
        envelope = excluded.envelope";

const VOLUME_KEY: &str = "SELECT key FROM volumes WHERE id = ?1";

const SET_VOLUME_KEY: &str = "UPDATE volumes SET key = ?2 WHERE id = ?1";

const BACKUP_KEY: &str = "SELECT key FROM volume_backups WHERE id = ?1";

const CHECKPOINT_KEY: &str =
    "SELECT key FROM checkpoint_volume_keys WHERE checkpoint = ?1 AND mount = ?2";

const KEEP_CHECKPOINT_KEY: &str = "
    INSERT INTO checkpoint_volume_keys (checkpoint, mount, key)
    SELECT ?1, ?2, key FROM volumes WHERE id = ?3 AND key IS NOT NULL";

const HAS_KEYRING: &str = "SELECT EXISTS(SELECT 1 FROM keyring_terms)";

// Keys that no volume, backup, or checkpoint names any more.
pub(crate) const SWEEP: &str = "
    DELETE FROM volume_keys
    WHERE NOT EXISTS (SELECT 1 FROM volumes v WHERE v.key = volume_keys.id)
        AND NOT EXISTS (SELECT 1 FROM volume_backups b WHERE b.key = volume_keys.id)
        AND NOT EXISTS (SELECT 1 FROM checkpoint_volume_keys c WHERE c.key = volume_keys.id)";

// The generation of a key stored plain, by a cluster without a keyring.
const PLAIN: u64 = 0;

// A stored volume key: its ID, the project whose key sealed it, and that
// key's generation.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StoredKey {
    pub(crate) id: VolumeKeyId,

    pub(crate) project: ProjectId,

    pub(crate) generation: u64,
}

impl StoredKey {
    fn context(self, authority: Uuid) -> Result<Context> {
        Ok(Context::volume_key(
            authority,
            self.project.as_uuid(),
            self.id.as_uuid(),
            self.generation,
        )?)
    }
}

fn stored(connection: &Connection, id: VolumeKeyId) -> Result<(StoredKey, Vec<u8>)> {
    records::row(connection, KEY, [id], |row| {
        Ok((
            StoredKey {
                id,
                project: row.get(0)?,
                generation: row.get(1)?,
            },
            row.get::<_, Vec<u8>>(2)?,
        ))
    })?
    .ok_or_else(|| StoreError::corrupt("a volume names a key that is gone"))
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

// Stores `key` under `id` for `project`: sealed under the project's newest
// data key, or plain in a cluster without a keyring.
pub(crate) fn store(
    connection: &Connection,
    root: Option<&SealingKey>,
    authority: Uuid,
    id: VolumeKeyId,
    project: ProjectId,
    key: &SealingKey,
) -> Result<()> {
    if !records::exists(connection, HAS_KEYRING, [])? {
        records::execute(
            connection,
            PUT_KEY,
            params![id, project, PLAIN, key.expose()],
        )?;
        return Ok(());
    }

    let root = root.ok_or_else(|| StoreError::busy("the keyring is sealed; see capsid keyring"))?;
    let (generation, sealer) = current_project_key(connection, root, authority, project)?;
    let stored = StoredKey {
        id,
        project,
        generation,
    };
    let envelope = sealer.seal_key(stored.context(authority)?, key)?;
    records::execute(
        connection,
        PUT_KEY,
        params![id, project, generation, envelope],
    )?;
    Ok(())
}

// The key that a new volume's data comes encrypted with: the one its source
// names. A volume without a source, or whose source never had a key, holds
// zeros until a guest formats it.
pub(crate) fn inherited(connection: &Connection, volume: &Volume) -> Result<Option<VolumeKeyId>> {
    let key = match volume.source {
        None => None,
        Some(Source::Volume { id }) => records::value(connection, VOLUME_KEY, [id])?,
        Some(Source::Backup { id }) => records::value(connection, BACKUP_KEY, [id])?,
        Some(Source::Checkpoint { id, mount }) => {
            records::value(connection, CHECKPOINT_KEY, params![id, mount])?
        }
    };
    Ok(key.flatten())
}

// Records the keys of the volumes a checkpoint copies, by mount, so that its
// forks find them after the volumes are gone.
pub(crate) fn keep_for_checkpoint(
    connection: &Connection,
    checkpoint: CheckpointId,
    volumes: &[VolumeId],
) -> Result<()> {
    for (mount, volume) in volumes.iter().enumerate() {
        records::execute(
            connection,
            KEEP_CHECKPOINT_KEY,
            params![checkpoint, mount, volume],
        )?;
    }
    Ok(())
}

impl ControllerStore {
    // The key of a Firecracker volume, for the worker that holds it and runs
    // `instance`, which mounts it. The first ask makes it; a copy from
    // another project gets a key of its own with the same bytes.
    pub fn volume_key(
        &mut self,
        keyring: &Keyring,
        node: NodeId,
        instance: InstanceId,
        volume: VolumeId,
    ) -> Result<SealingKey> {
        let found = instances::find(&self.connection, instance)?;
        let record = super::find(&self.connection, volume)?;
        if found.worker != node
            || record.worker != node
            || !found.spec.mounts.iter().any(|mount| mount.volume == volume)
        {
            return Err(StoreError::denied(
                "the worker neither holds the volume nor runs an instance that mounts it",
            ));
        }

        self.key_of(keyring, &record)
    }

    // The key of a Firecracker volume, made on the first ask.
    pub(crate) fn key_of(&mut self, keyring: &Keyring, record: &Volume) -> Result<SealingKey> {
        if record.spec.runtime != Runtime::Firecracker {
            return Err(StoreError::invalid(
                "only a Firecracker volume is encrypted",
            ));
        }

        let volume = record.id;
        let authority = self.authority_epoch()?.uuid();
        let root = keyring.root().ok();
        let named: Option<VolumeKeyId> =
            records::value(&self.connection, VOLUME_KEY, [volume])?.flatten();
        if let Some(id) = named {
            let (key, envelope) = stored(&self.connection, id)?;
            let opened = open(&self.connection, root.as_ref(), authority, key, &envelope)?;
            if key.project == record.project {
                return Ok(opened);
            }

            let tx = self.connection.write()?;
            let own = VolumeKeyId::new();
            store(&tx, root.as_ref(), authority, own, record.project, &opened)?;
            records::execute(&tx, SET_VOLUME_KEY, params![volume, own])?;
            tx.commit()?;
            return Ok(opened);
        }

        let tx = self.connection.write()?;
        let key = SealingKey::random()?;
        let id = VolumeKeyId::new();
        store(&tx, root.as_ref(), authority, id, record.project, &key)?;
        records::execute(&tx, SET_VOLUME_KEY, params![volume, id])?;
        tx.commit()?;
        Ok(key)
    }
}
