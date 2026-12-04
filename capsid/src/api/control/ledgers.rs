use capsid_model::{
    RequestId, Valid,
    ledger::{AppendRequest, Appended, Ledger, Page, Query, SnapshotRequest, Writer},
};

use capsid_controller::{Context, Request};
use capsid_guest_gateway::{self as guest, GuestCall, GuestReply};
use capsid_error::Result;

pub(crate) struct Create {
    pub(crate) request_id: RequestId,
    pub(crate) spec: Valid<capsid_model::ledger::Spec>,
}

impl Request for Create {
    type Reply = Ledger;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Ledger> {
        Ok(context.store.create_ledger(self.request_id, self.spec)?)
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
    pub(crate) target: String,
}

impl Request for Get {
    type Reply = Ledger;

    fn run(self, context: Context<'_>) -> Result<Ledger> {
        Ok(context.store.find_ledger(&self.target)?)
    }
}

pub(crate) struct Remove {
    pub(crate) target: String,

    pub(crate) request_id: RequestId,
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
    pub(crate) target: String,

    pub(crate) request: AppendRequest,
}

impl Request for Append {
    type Reply = Appended;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, Context { store, wall, .. }: Context<'_>) -> Result<Appended> {
        let ledger = store.find_ledger(&self.target)?.id;
        Ok(store.append_ledger(ledger, Writer::Operator, &self.request, wall)?)
    }
}

pub(crate) struct Read {
    pub(crate) target: String,

    pub(crate) query: Query,
}

impl Request for Read {
    type Reply = Page;

    fn run(self, Context { store, .. }: Context<'_>) -> Result<Page> {
        let ledger = store.find_ledger(&self.target)?.id;
        Ok(store.read_ledger(ledger, self.query)?)
    }
}

pub(crate) struct Snapshot {
    pub(crate) target: String,

    pub(crate) request: SnapshotRequest,
}

impl Request for Snapshot {
    type Reply = capsid_model::ledger::Snapshot;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(
        self,
        Context { store, wall, .. }: Context<'_>,
    ) -> Result<capsid_model::ledger::Snapshot> {
        let ledger = store.find_ledger(&self.target)?.id;
        Ok(store.snapshot_ledger(ledger, Writer::Operator, &self.request, wall)?)
    }
}

pub(crate) struct Guest {
    pub(crate) call: GuestCall,
}

impl Request for Guest {
    type Reply = GuestReply;

    fn run(
        self,
        Context {
            root, store, wall, ..
        }: Context<'_>,
    ) -> Result<GuestReply> {
        guest::execute(root, store, None, &self.call, wall)
    }
}
