// What a worker asks one that sequences shards: for the sandboxes that it runs,
// or for a shard of its own that follows another one. The bytes of entries and
// snapshots travel beside a request and its reply.

use std::{future::Future, pin::Pin};

use capsid_error::Result;
use capsid_model::{
    NodeId, ShardId,
    ledger::{Answer, Call, End, ReadOutcome, TailOutcome},
};
use serde::{Deserialize, Serialize};

// A shard, and the index of the first entry that its reader wants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Wanted {
    pub shard: ShardId,

    pub from: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "ask", rename_all = "snake_case", deny_unknown_fields)]
pub enum Ask {
    Call {
        shard: ShardId,

        call: Call,
    },

    // Waits until one of the shards has news.
    Read {
        shards: Vec<Wanted>,

        limit: usize,

        wait_ms: u64,
    },

    Tails {
        shards: Vec<ShardId>,
    },

    // How a shard ended, once a majority of its replicas hold that.
    End {
        shard: ShardId,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "told", rename_all = "snake_case", deny_unknown_fields)]
pub enum Told {
    Answer { answer: Box<Answer> },

    // The shards with news and those that didn't answer.
    Read { shards: Vec<(ShardId, ReadOutcome)> },

    Tails { shards: Vec<(ShardId, TailOutcome)> },

    End { end: Option<End> },
}

pub type Bodies = Vec<Vec<u8>>;

pub type Telling<'a> = Pin<Box<dyn Future<Output = Result<(Told, Bodies)>> + Send + 'a>>;

// The way to the sequencers on other workers. One that nobody waits for any more
// may stop looking for news.
pub trait Sequencers: Send + Sync + 'static {
    fn ask(&self, node: NodeId, ask: Ask, bodies: Bodies) -> Telling<'_>;
}
