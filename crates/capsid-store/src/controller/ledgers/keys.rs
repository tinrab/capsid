use capsid_database::{Result, StoreError};
use capsid_host::secret::{Context, Keyring, SealingKey};
use capsid_model::{LedgerId, NodeId, ShardId, ledger::ShardState};

use crate::controller::{
    ControllerStore,
    keyring::{SealedKeys, Slot, sealed_keys},
    ledgers::get_shard,
};

pub(crate) const LEDGER_KEYS: SealedKeys<LedgerId> =
    sealed_keys!("ledger_keys", "ledger", |authority, slot, generation| {
        Context::ledger_key(authority, slot.project, slot.id, generation)
    });

impl ControllerStore {
    // The data key that a shard's replicas encrypt its entries and snapshots
    // with on their workers' disks, for a worker that keeps one. The first ask
    // for a shard of a ledger makes the ledger's.
    pub fn ledger_shard_key(
        &mut self,
        keyring: &Keyring,
        node: NodeId,
        shard: ShardId,
    ) -> Result<SealingKey> {
        let record = get_shard(&self.connection, shard)?
            .filter(|shard| shard.state != ShardState::Removed && shard.keeps(node))
            .ok_or_else(|| StoreError::denied("the worker keeps no replica of the shard"))?;

        let authority = self.authority_epoch();
        let root = keyring.root().ok();
        if let Some((_, key)) =
            LEDGER_KEYS.get(&self.connection, root.as_ref(), authority, record.ledger, 0)?
        {
            return Ok(SealingKey::from_bytes(key.expose())?.of_ledger_shard(shard)?);
        }

        let tx = self.connection.write()?;
        let key = SealingKey::random()?;
        LEDGER_KEYS.insert(
            &tx,
            root.as_ref(),
            authority,
            Slot::only(record.ledger, record.project),
            key.expose(),
        )?;
        tx.commit()?;
        Ok(key.of_ledger_shard(shard)?)
    }
}
