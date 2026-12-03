use cell_model::{
    RequestId,
    relocation::{MoveRequest, Relocation},
};
use cell_store::PoolAccess;
use uuid::Uuid;

use crate::{
    controller::{Context, Request},
    error::{Error, Result},
    worker::IntentStore,
};

pub(crate) struct Move {
    pub(crate) target: String,

    pub(crate) request: MoveRequest,
}

impl Request for Move {
    type Reply = Relocation;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Relocation> {
        let Context {
            store, management, ..
        } = context;
        let instance = store.find_instance(&self.target)?;
        store.pool_access(instance.id, PoolAccess::Lifecycle)?;
        if management.busy(instance.id) || store.management_busy(instance.id)? {
            return Err(Error::conflict(
                "instance is owned by a file-management operation",
            ));
        }
        Ok(store.create_relocation(&self.target, &self.request, None)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Relocation>;

    fn run(self, context: Context<'_>) -> Result<Vec<Relocation>> {
        Ok(context.store.list_relocations()?)
    }
}

pub(crate) struct Get {
    pub(crate) id: Uuid,
}

impl Request for Get {
    type Reply = Relocation;

    fn run(self, context: Context<'_>) -> Result<Relocation> {
        Ok(context.store.find_relocation(self.id)?)
    }
}
