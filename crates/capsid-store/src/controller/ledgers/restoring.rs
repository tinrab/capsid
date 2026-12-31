// The shards that lost every worker that kept their entries, and how a backup
// brings them back.

use capsid_database::{Result, StoreError, records};
use capsid_model::{
    ShardId,
    ledger::{Shard, ShardState},
    time::UnixMillis,
};

use crate::controller::{
    ControllerStore,
    ledgers::{
        get_shard,
        shards::{UNASSIGNED, delete_position},
        update_shard,
    },
};

const LIST_LOST_SHARDS: &str = "
    SELECT record FROM ledger_shards
    WHERE state = 'lost' OR state = 'active' AND json_extract(record, '$.restoring') = 1
    ORDER BY ledger, number";

// Those of ledgers that the API still fills from others are left out.
const LIST_COPIED_SHARDS: &str = "
    SELECT ledger_shards.record FROM ledger_shards
    JOIN ledgers ON ledgers.id = ledger_shards.ledger
    WHERE ledger_shards.state <> 'removed'
        AND json_extract(ledgers.record, '$.source') IS NULL
    ORDER BY ledger_shards.ledger, ledger_shards.number";

impl ControllerStore {
    // The shards that a backup of the cluster has to have.
    pub fn copied_ledger_shards(&self) -> Result<Vec<Shard>> {
        records::list(&self.connection, LIST_COPIED_SHARDS, [])
    }

    // Those that are lost, and those that a backup is bringing back.
    pub fn lost_ledger_shards(&self) -> Result<Vec<Shard>> {
        records::list(&self.connection, LIST_LOST_SHARDS, [])
    }

    // Gives a lost shard new workers, whose sequencer takes only what a backup
    // has of it until `ledger_shard_restored`.
    pub fn restore_ledger_shard(&mut self, shard: ShardId, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let mut shard = lost(get_shard(&tx, shard)?)?;
        if shard.state == ShardState::Lost {
            shard.state = ShardState::Active;
            shard.restoring = true;
            shard.segments.clear();
            shard.snapshots.clear();
            shard.recovering = None;
            shard.waiting = Some(UNASSIGNED.to_owned());
            delete_position(&tx, shard.id)?;
            update_shard(&tx, &mut shard, now)?;
        }

        tx.commit()
    }

    // Lets every call to a shard in, since all that the backup had is there.
    pub fn ledger_shard_restored(&mut self, shard: ShardId, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let mut shard = lost(get_shard(&tx, shard)?)?;
        shard.restoring = false;
        update_shard(&tx, &mut shard, now)?;
        tx.commit()
    }
}

fn lost(shard: Option<Shard>) -> Result<Shard> {
    shard
        .filter(|shard| shard.state == ShardState::Lost || shard.restoring)
        .ok_or_else(|| StoreError::conflict("the ledger was removed while its shard came back"))
}
