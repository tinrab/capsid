use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    RequestId, Valid,
    private_network::{CreateRequest, Inspection, Network, ShareRequest},
};

pub(crate) struct Create {
    pub request: CreateRequest,
}

impl Request for Create {
    type Reply = Network;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Network> {
        Ok(context.store.create_private_network(
            self.request.request_id,
            Valid::create(self.request.spec)?,
            context.wall,
        )?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Network>;

    fn run(self, context: Context<'_>) -> Result<Vec<Network>> {
        Ok(context.store.list_private_networks()?)
    }
}

pub(crate) struct Get {
    pub target: String,
}

impl Request for Get {
    type Reply = Network;

    fn run(self, context: Context<'_>) -> Result<Network> {
        Ok(context.store.find_private_network(&self.target)?)
    }
}

pub(crate) struct Status {
    pub target: String,
}

impl Request for Status {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        Ok(context.store.inspect_private_network(&self.target)?)
    }
}

pub(crate) struct Remove {
    pub target: String,

    pub request_id: RequestId,
}

impl Request for Remove {
    type Reply = Network;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Network> {
        Ok(context
            .store
            .remove_private_network(&self.target, self.request_id, context.wall)?)
    }
}

pub(crate) struct Share {
    pub target: String,

    pub request: ShareRequest,
}

impl Request for Share {
    type Reply = Network;

    fn run(self, context: Context<'_>) -> Result<Network> {
        Ok(context.store.share_private_service(
            &self.target,
            &self.request.service,
            self.request.shared,
        )?)
    }
}
