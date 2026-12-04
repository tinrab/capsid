use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    RelocationId, RequestId,
    relocation::{MoveRequest, Relocation},
    workload::State,
};
use capsid_store::PoolAccess;
use capsid_worker::IntentStore;

pub(crate) struct Move {
    pub target: String,

    pub request: MoveRequest,
}

impl Request for Move {
    type Reply = Relocation;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Relocation> {
        let instance = context.store.find_instance(&self.target)?;
        context
            .store
            .pool_access(instance.id, PoolAccess::Lifecycle)?;
        if context.management.busy(instance.id) || context.store.management_busy(instance.id)? {
            return Err(Error::conflict(
                "instance is owned by a file-management operation",
            ));
        }
        Ok(context
            .store
            .create_relocation(&self.target, &self.request, None)?)
    }
}

pub(crate) struct MoveService {
    pub target: String,

    pub request: MoveRequest,
}

impl Request for MoveService {
    type Reply = Relocation;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Relocation> {
        if let Some(record) = context
            .store
            .get_relocation_request(self.request.request_id)?
        {
            return Ok(record);
        }

        let workload = context.store.find_workload(self.target.as_str())?;
        let instance = workload
            .replicas
            .iter()
            .find_map(|replica| match replica.state {
                State::Bound { instance } => Some(instance),
                _ => None,
            })
            .ok_or_else(|| Error::conflict("the service has no serving replica to move"))?;
        Ok(context
            .store
            .create_relocation(instance, &self.request, None)?)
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
    pub id: RelocationId,
}

impl Request for Get {
    type Reply = Relocation;

    fn run(self, context: Context<'_>) -> Result<Relocation> {
        Ok(context.store.find_relocation(self.id)?)
    }
}
