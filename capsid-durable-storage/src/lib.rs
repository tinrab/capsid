mod shard;
mod shards;

pub use shard::{ShardStore, Stored, remove_class};
pub use shards::{Caller, Shards};
