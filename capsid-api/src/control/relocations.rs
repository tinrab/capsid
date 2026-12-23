use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    RelocationId, RequestId,
    relocation::{MoveRequest, Relocation},
};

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
        Ok(context
            .store
            .move_instance(&self.target, &self.request, context.wall)?)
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
        Ok(context
            .store
            .move_workload(&self.target, &self.request, context.wall)?)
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
