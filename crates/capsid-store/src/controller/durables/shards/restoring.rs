// What a backup of the cluster needs to know of the shards, and how one brings
// lost ones back.

use capsid_database::{Result, StoreError, records};
use capsid_model::{
    DurableClassId, NodeId,
    durable::{DurableClass, Shard},
};
use rusqlite::{Connection, params};

use crate::controller::{
    ControllerStore,
    durables::shards::{LIST_STORAGE_CLASSES, SHARD_BY_NUMBER, of_class, update},
};

impl ControllerStore {
    // The shards of every class that some worker keeps or kept.
    pub fn stored_shards(&self) -> Result<Vec<(DurableClass, Vec<Shard>)>> {
        let tx = self.connection.snapshot()?;
        let mut stored = Vec::new();
        for class in records::list::<DurableClass>(&tx, LIST_STORAGE_CLASSES, [])? {
            let mut shards = of_class(&tx, class.id)?;
            shards.retain(|shard| shard.lost || !shard.replicas.is_empty());
            if !shards.is_empty() {
                stored.push((class, shards));
            }
        }
        Ok(stored)
    }

    pub fn lost_shards(&self) -> Result<Vec<(DurableClass, Vec<Shard>)>> {
        let mut lost = self.stored_shards()?;
        lost.retain_mut(|(_, shards)| {
            shards.retain(|shard| shard.lost);
            !shards.is_empty()
        });
        Ok(lost)
    }

    // Has a lost shard given a worker for what a backup has of it. Its objects
    // stay closed to calls until `shard_restored`.
    pub fn restore_shard(&mut self, class: DurableClassId, index: u16) -> Result<()> {
        let tx = self.connection.write()?;
        let mut shard = lost(&tx, class, index)?;
        if !shard.restoring {
            shard.restoring = true;
            update(&tx, &shard)?;
        }

        tx.commit()
    }

    // Worker `node` has all that the backup had, from where the shard goes on.
    pub fn shard_restored(
        &mut self,
        class: DurableClassId,
        index: u16,
        node: NodeId,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let mut shard = lost(&tx, class, index)?;
        if !shard.restoring || shard.replicas != [node] {
            return Err(StoreError::busy(format!(
                "shard {index} of durable class {class} moved while it came back"
            )));
        }

        shard.lost = false;
        shard.restoring = false;
        update(&tx, &shard)?;
        tx.commit()
    }
}

fn lost(connection: &Connection, class: DurableClassId, index: u16) -> Result<Shard> {
    records::get(connection, SHARD_BY_NUMBER, params![class, index])?
        .filter(|shard: &Shard| shard.lost)
        .ok_or_else(|| {
            StoreError::conflict(format!(
                "shard {index} of durable class {class} was removed while it came back"
            ))
        })
}
