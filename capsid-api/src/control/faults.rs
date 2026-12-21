use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    FaultId, RequestId, Valid,
    fault::{Fault, Spec},
};

pub(crate) struct Create {
    pub request_id: RequestId,
    pub spec: Spec,
}

impl Request for Create {
    type Reply = Fault;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Fault> {
        let spec = Valid::create(self.spec)?;
        Ok(context
            .store
            .create_fault(self.request_id, spec, context.wall)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Fault>;

    fn run(self, context: Context<'_>) -> Result<Vec<Fault>> {
        Ok(context.store.list_faults()?)
    }
}

fn id(target: &str) -> Result<FaultId> {
    target
        .parse()
        .map_err(|error| Error::invalid("a fault is named by its ID").with_source(error))
}

pub(crate) struct Inspect {
    pub target: String,
}

impl Request for Inspect {
    type Reply = Fault;

    fn run(self, context: Context<'_>) -> Result<Fault> {
        Ok(context.store.find_fault(id(&self.target)?)?)
    }
}

pub(crate) struct Remove {
    pub target: String,
}

impl Request for Remove {
    type Reply = Fault;

    fn run(self, context: Context<'_>) -> Result<Fault> {
        Ok(context
            .store
            .remove_fault(id(&self.target)?, context.wall)?)
    }
}
