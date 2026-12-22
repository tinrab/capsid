use capsid_database::{Result, StoreError};
use capsid_host::secret::{Context, Keyring, SealingKey};
use capsid_model::{LedgerId, NodeId, ledger::State};

use crate::controller::{
    ControllerStore,
    keyring::{SealedKeys, Slot, sealed_keys},
};

pub(crate) const LEDGER_KEYS: SealedKeys<LedgerId> =
    sealed_keys!("ledger_keys", "ledger", |authority, slot, generation| {
        Context::ledger_key(
            authority,
            slot.project.as_uuid(),
            slot.id.as_uuid(),
            generation,
        )
    });

impl ControllerStore {
    // The data key that a ledger's replicas encrypt its entries and
    // snapshots with on their workers' disks, for a worker that keeps one.
    // The first ask makes it.
    pub fn ledger_key(
        &mut self,
        keyring: &Keyring,
        node: NodeId,
        ledger: LedgerId,
    ) -> Result<SealingKey> {
        let record = super::find(&self.connection, ledger)?;
        if record.state == State::Removed || !record.keeps(node) {
            return Err(StoreError::denied(
                "the worker keeps no replica of the ledger",
            ));
        }

        let authority = self.authority_epoch()?.uuid();
        let root = keyring.root().ok();
        if let Some((_, key)) =
            LEDGER_KEYS.get(&self.connection, root.as_ref(), authority, ledger, 0)?
        {
            return Ok(SealingKey::from_bytes(key.expose())?);
        }

        let tx = self.connection.write()?;
        let key = SealingKey::random()?;
        LEDGER_KEYS.insert(
            &tx,
            root.as_ref(),
            authority,
            Slot::only(ledger, record.project),
            key.expose(),
        )?;
        tx.commit()?;
        Ok(key)
    }
}
