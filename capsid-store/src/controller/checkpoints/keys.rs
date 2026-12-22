use capsid_database::{Result, StoreError, records};
use capsid_host::secret::{Context, Keyring, SealingKey};
use capsid_model::{
    AttemptId, CheckpointId,
    checkpoint::{Checkpoint, State},
};

use crate::{
    controller::{
        ControllerStore,
        keyring::{SealedKeys, Slot, sealed_keys},
    },
    named,
};

pub(crate) const CHECKPOINT_KEYS: SealedKeys<CheckpointId> = sealed_keys!(
    "checkpoint_keys",
    "checkpoint",
    |authority, slot, generation| {
        Context::checkpoint_key(
            authority,
            slot.project.as_uuid(),
            slot.id.as_uuid(),
            generation,
        )
    }
);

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
        let record: Checkpoint = named::find_id(&self.connection, &checkpoint)?;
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
        if let Some((_, key)) =
            CHECKPOINT_KEYS.get(&self.connection, root.as_ref(), authority, checkpoint, 0)?
        {
            return Ok(SealingKey::from_bytes(key.expose())?);
        }

        if !capturing {
            return Err(StoreError::corrupt("the checkpoint has no key"));
        }

        let tx = self.connection.write()?;
        let key = SealingKey::random()?;
        CHECKPOINT_KEYS.insert(
            &tx,
            root.as_ref(),
            authority,
            Slot::only(checkpoint, record.project),
            key.expose(),
        )?;
        tx.commit()?;
        Ok(key)
    }
}
