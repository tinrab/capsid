use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_guest_gateway::{self as guest, GuestCall, GuestReply};
use capsid_model::{
    RequestId, Valid,
    ledger::{AppendRequest, Appended, Ledger, Page, Query, SnapshotRequest, Writer},
};

pub(crate) struct Create {
    pub request_id: RequestId,
    pub spec: capsid_model::ledger::Spec,
}

impl Request for Create {
    type Reply = Ledger;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Ledger> {
        let spec = Valid::create(self.spec)?;
        Ok(context.store.create_ledger(self.request_id, spec)?)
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

    pub request_id: RequestId,
}

impl Request for Remove {
    type Reply = Ledger;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Ledger> {
        Ok(context.store.remove_ledger(&self.target, self.request_id)?)
    }
}

pub(crate) struct Append {
    pub target: String,

    pub request: AppendRequest,
}

impl Request for Append {
    type Reply = Appended;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Appended> {
        let ledger = context.store.find_ledger(&self.target)?.id;
        Ok(context
            .store
            .append_ledger(ledger, Writer::Operator, &self.request, context.wall)?)
    }
}

pub(crate) struct Read {
    pub target: String,

    pub query: Query,
}

impl Request for Read {
    type Reply = Page;

    fn run(self, context: Context<'_>) -> Result<Page> {
        let ledger = context.store.find_ledger(&self.target)?.id;
        Ok(context.store.read_ledger(ledger, self.query)?)
    }
}

pub(crate) struct Snapshot {
    pub target: String,

    pub request: SnapshotRequest,
}

impl Request for Snapshot {
    type Reply = capsid_model::ledger::Snapshot;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<capsid_model::ledger::Snapshot> {
        let ledger = context.store.find_ledger(&self.target)?.id;
        Ok(context
            .store
            .snapshot_ledger(ledger, Writer::Operator, &self.request, context.wall)?)
    }
}

pub(crate) struct Guest {
    pub call: GuestCall,
}

impl Request for Guest {
    type Reply = GuestReply;

    fn run(self, context: Context<'_>) -> Result<GuestReply> {
        guest::execute(
            context.root,
            context.store,
            context.keyring,
            None,
            &self.call,
            context.wall,
            &context.boot,
        )
    }
}
