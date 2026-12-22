use capsid_database::{Resource, Result, StoreError, records};
use capsid_host::secret::{Context, Keyring, SealingKey};
use capsid_model::{
    CheckpointId, InstanceId, NodeId, Runtime, VolumeId, VolumeKeyId,
    volume::{Source, Volume},
};
use rusqlite::{Connection, params};
use uuid::Uuid;

use crate::controller::{
    ControllerStore, instances,
    keyring::{SealedKeys, Slot, sealed_keys},
};

pub(crate) const VOLUME_KEYS: SealedKeys<VolumeKeyId> =
    sealed_keys!("volume_keys", "id", |authority, slot, generation| {
        Context::volume_key(
            authority,
            slot.project.as_uuid(),
            slot.id.as_uuid(),
            generation,
        )
    });

const VOLUME_KEY: &str = "SELECT key FROM volumes WHERE id = ?1";

const SET_VOLUME_KEY: &str = "UPDATE volumes SET key = ?2 WHERE id = ?1";

const BACKUP_KEY: &str = "SELECT key FROM volume_backups WHERE id = ?1";

const CHECKPOINT_KEY: &str =
    "SELECT key FROM checkpoint_volume_keys WHERE checkpoint = ?1 AND mount = ?2";

const KEEP_CHECKPOINT_KEY: &str = "
    INSERT INTO checkpoint_volume_keys (checkpoint, mount, key)
    SELECT ?1, ?2, key FROM volumes WHERE id = ?3 AND key IS NOT NULL";

// Keys that no volume, backup, or checkpoint names any more.
pub(crate) const SWEEP: &str = "
    DELETE FROM volume_keys
    WHERE NOT EXISTS (SELECT 1 FROM volumes v WHERE v.key = volume_keys.id)
        AND NOT EXISTS (SELECT 1 FROM volume_backups b WHERE b.key = volume_keys.id)
        AND NOT EXISTS (SELECT 1 FROM checkpoint_volume_keys c WHERE c.key = volume_keys.id)";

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

        let authority = self.authority_epoch()?.uuid();
        let root = keyring.root().ok();
        let named: Option<VolumeKeyId> =
            records::value(&self.connection, VOLUME_KEY, [record.id])?.flatten();
        if let Some(id) = named {
            let (project, opened) = VOLUME_KEYS
                .get(&self.connection, root.as_ref(), authority, id, 0)?
                .ok_or_else(|| StoreError::corrupt("a volume names a key that is gone"))?;
            let key = SealingKey::from_bytes(opened.expose())?;
            if project != record.project {
                self.keep_volume_key(root.as_ref(), authority, record, &key)?;
            }

            return Ok(key);
        }

        let key = SealingKey::random()?;
        self.keep_volume_key(root.as_ref(), authority, record, &key)?;
        Ok(key)
    }

    fn keep_volume_key(
        &mut self,
        root: Option<&SealingKey>,
        authority: Uuid,
        volume: &Volume,
        key: &SealingKey,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let id = VolumeKeyId::new();
        VOLUME_KEYS.insert(
            &tx,
            root,
            authority,
            Slot::only(id, volume.project),
            key.expose(),
        )?;
        records::update(
            &tx,
            SET_VOLUME_KEY,
            params![volume.id, id],
            Resource::Volume,
            volume.id,
        )?;
        tx.commit()
    }
}
