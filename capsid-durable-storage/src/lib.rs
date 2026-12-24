mod keys;
mod meters;
mod replica;
mod seat;
mod shard;
mod shards;

use capsid_model::DurableClassId;
pub use keys::{Keys, Turn};
pub use replica::{ObjectClaim, Reply, Request};
pub use seat::{KeySeat, Message};
pub use shard::{ObjectFile, Stored, Version, Writer};
pub use shards::{Caller, Loaded, Shards};

// A shard of a durable class: the class and the shard's index.
type ShardKey = (DurableClassId, u16);

// A durable's key within its class.
type KeyName = (DurableClassId, String);
