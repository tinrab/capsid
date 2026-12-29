use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    IdempotentRequest, LedgerId, Name, RequestId, Valid,
    ledger::{self, Ledger, SnapshotObject},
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
    type Reply = Vec<Ledger>;

    fn run(self, context: Context<'_>) -> Result<Vec<Ledger>> {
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

pub(crate) struct KeepObjects {
    pub ledger: LedgerId,

    pub index: u64,

    pub objects: Vec<SnapshotObject>,
}

impl Request for KeepObjects {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        Ok(context.store.keep_snapshot_objects(
            self.ledger,
            self.index,
            &self.objects,
            context.wall,
        )?)
    }
}

pub(crate) struct Fork {
    pub request_id: RequestId,

    pub source: LedgerId,

    pub name: Name,

    pub at: u64,
}

impl Request for Fork {
    type Reply = Ledger;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Ledger> {
        Ok(context.store.fork_ledger(
            self.request_id,
            self.source,
            &self.name,
            self.at,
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
