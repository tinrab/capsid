use cell_model::{RequestId, time::UnixMillis};

use super::{Owners, Request};
use crate::{
    error::Result,
    guest::{self, GuestCall, GuestReply},
    ledger::{self, AppendRequest, Appended, Ledger, Page, Query, SnapshotRequest, Writer},
};

pub(crate) struct Create {
    pub(crate) request: ledger::CreateRequest,
}

impl Request for Create {
    type Reply = Ledger;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, owners: Owners<'_>) -> Result<Ledger> {
        Ok(owners
            .store
            .create_ledger(self.request.request_id, self.request.spec)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Ledger>;

    fn run(self, owners: Owners<'_>) -> Result<Vec<Ledger>> {
        Ok(owners.store.list_ledgers()?)
    }
}

pub(crate) struct Get {
    pub(crate) target: String,
}

impl Request for Get {
    type Reply = Ledger;

    fn run(self, owners: Owners<'_>) -> Result<Ledger> {
        Ok(owners.store.find_ledger(&self.target)?)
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

    fn run(self, owners: Owners<'_>) -> Result<Ledger> {
        Ok(owners.store.remove_ledger(&self.target, self.request_id)?)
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

    fn run(self, Owners { store, .. }: Owners<'_>) -> Result<Appended> {
        let ledger = store.find_ledger(&self.target)?.id;
        let now = UnixMillis::now();
        Ok(store.append_ledger(ledger, Writer::Operator, &self.request, now)?)
    }
}

pub(crate) struct Read {
    pub(crate) target: String,

    pub(crate) query: Query,
}

impl Request for Read {
    type Reply = Page;

    fn run(self, Owners { store, .. }: Owners<'_>) -> Result<Page> {
        let ledger = store.find_ledger(&self.target)?.id;
        Ok(store.read_ledger(ledger, self.query)?)
    }
}

pub(crate) struct Snapshot {
    pub(crate) target: String,

    pub(crate) request: SnapshotRequest,
}

impl Request for Snapshot {
    type Reply = ledger::Snapshot;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, Owners { store, .. }: Owners<'_>) -> Result<ledger::Snapshot> {
        let ledger = store.find_ledger(&self.target)?.id;
        let now = UnixMillis::now();
        Ok(store.snapshot_ledger(ledger, Writer::Operator, &self.request, now)?)
    }
}

pub(crate) struct Guest {
    pub(crate) call: GuestCall,
}

impl Request for Guest {
    type Reply = GuestReply;

    fn run(self, Owners { root, store, .. }: Owners<'_>) -> Result<GuestReply> {
        guest::execute(root, store, None, &self.call, UnixMillis::now())
    }
}
