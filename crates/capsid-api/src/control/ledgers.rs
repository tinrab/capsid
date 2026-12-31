use std::collections::BTreeMap;

use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    IdempotentRequest, LedgerId, RequestId, Valid,
    ledger::{self, Ledger, LedgerStatus, Shard, ShardStatus, SnapshotObject},
};

pub(crate) struct Create {
    pub request: ledger::CreateRequest,
}

impl Request for Create {
    type Reply = Ledger;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Ledger> {
        let spec = Valid::create(self.request.spec)?;
        Ok(context
            .store
            .create_ledger(self.request.request_id, spec, context.wall)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<LedgerStatus>;

    fn run(self, context: Context<'_>) -> Result<Vec<LedgerStatus>> {
        Ok(context.store.list_ledgers()?)
    }
}

pub(crate) struct Get {
    pub target: String,
}

impl Request for Get {
    type Reply = Ledger;

    fn run(self, context: Context<'_>) -> Result<Ledger> {
        Ok(context.store.find_ledger(&self.target)?)
    }
}

pub(crate) struct Status {
    pub target: String,
}

impl Request for Status {
    type Reply = LedgerStatus;

    fn run(self, context: Context<'_>) -> Result<LedgerStatus> {
        Ok(context.store.ledger_status(&self.target)?)
    }
}

pub(crate) struct ListShards {
    pub ledger: LedgerId,

    // The number of the last shard of the page before.
    pub after: Option<u32>,
}

impl Request for ListShards {
    type Reply = Vec<ShardStatus>;

    fn run(self, context: Context<'_>) -> Result<Vec<ShardStatus>> {
        Ok(context.store.list_shards(self.ledger, self.after)?)
    }
}

pub(crate) struct FindShard {
    pub ledger: LedgerId,

    pub number: u32,
}

impl Request for FindShard {
    type Reply = Shard;

    fn run(self, context: Context<'_>) -> Result<Shard> {
        Ok(context.store.find_shard(self.ledger, self.number)?)
    }
}

pub(crate) struct Remove {
    pub target: String,

    pub request: IdempotentRequest,
}

impl Request for Remove {
    type Reply = Ledger;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Ledger> {
        Ok(context
            .store
            .remove_ledger(&self.target, self.request.request_id, context.wall)?)
    }
}

pub(crate) struct Set {
    pub target: String,

    pub change: ledger::SetRequest,
}

impl Request for Set {
    type Reply = Ledger;

    fn run(self, context: Context<'_>) -> Result<Ledger> {
        let change = Valid::create(self.change)?;
        Ok(context
            .store
            .set_ledger(&self.target, &change, context.wall)?)
    }
}

pub(crate) struct Reopen {
    pub target: String,

    pub shard: u32,
}

impl Request for Reopen {
    type Reply = Shard;

    fn run(self, context: Context<'_>) -> Result<Shard> {
        Ok(context
            .store
            .reopen_shard(&self.target, self.shard, context.wall)?)
    }
}

pub(crate) struct KeepObjects {
    pub ledger: LedgerId,

    pub shard: u32,

    pub index: u64,

    pub objects: Vec<SnapshotObject>,
}

impl Request for KeepObjects {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        Ok(context.store.keep_snapshot_objects(
            self.ledger,
            self.shard,
            self.index,
            &self.objects,
            context.wall,
        )?)
    }
}

// The ledger that an earlier try of a fork made.
pub(crate) struct FindFork {
    pub source: LedgerId,

    pub request: ledger::ForkRequest,
}

impl Request for FindFork {
    type Reply = Option<Ledger>;

    fn run(self, context: Context<'_>) -> Result<Option<Ledger>> {
        let request = self.request;
        Ok(context.store.find_ledger_fork(
            request.request_id,
            self.source,
            &request.name,
            request.at,
        )?)
    }
}

pub(crate) struct Fork {
    pub source: LedgerId,

    pub request: ledger::ForkRequest,

    // The last index that it copies of each shard.
    pub through: BTreeMap<u32, u64>,
}

impl Request for Fork {
    type Reply = Ledger;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Ledger> {
        let request = self.request;
        Ok(context.store.fork_ledger(
            request.request_id,
            self.source,
            &request.name,
            request.at,
            &self.through,
            context.wall,
        )?)
    }
}

pub(crate) struct FinishFork {
    pub ledger: LedgerId,
}

impl Request for FinishFork {
    type Reply = Ledger;

    fn run(self, context: Context<'_>) -> Result<Ledger> {
        Ok(context.store.finish_fork(self.ledger, context.wall)?)
    }
}

pub(crate) struct CancelFork {
    pub ledger: LedgerId,
}

impl Request for CancelFork {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        Ok(context.store.cancel_fork(self.ledger, context.wall)?)
    }
}
