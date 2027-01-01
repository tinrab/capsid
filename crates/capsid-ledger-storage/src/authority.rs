use std::{future::Future, pin::Pin};

#[cfg(feature = "testing")]
use capsid_error::Error;
use capsid_error::Result;
use capsid_host::secret::SealingKey;
use capsid_model::ShardId;

pub type Asking<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

// What a worker asks the leader about the shards that it keeps.
pub trait LedgerAuthority: Send + Sync {
    // The data key of a shard, which only the leader holds.
    fn key(&self, shard: ShardId) -> Asking<'_, SealingKey>;

    // The index through which every named reader of the ledger has read a shard,
    // unless it has no such reader.
    fn floor(&self, shard: ShardId) -> Asking<'_, Option<u64>>;
}

// A worker that reaches no leader.
#[cfg(feature = "testing")]
pub struct NoLedgerAuthority;

#[cfg(feature = "testing")]
impl LedgerAuthority for NoLedgerAuthority {
    fn key(&self, _shard: ShardId) -> Asking<'_, SealingKey> {
        Box::pin(async { Err(Error::busy("this worker has no controller to give keys")) })
    }

    fn floor(&self, _shard: ShardId) -> Asking<'_, Option<u64>> {
        Box::pin(async { Err(Error::busy("this worker has no controller to ask")) })
    }
}
