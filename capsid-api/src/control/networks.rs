use capsid_attempt::{
    SupervisorConfig,
    private_network::{Route, verify_source},
};
use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_model::{
    RequestId, Valid,
    private_network::{ConnectRequest, Inspection, Network, NetworkSpec},
};
use capsid_runtime::Channel;
use capsid_store::Backend;

pub(crate) struct Connect {
    pub request: ConnectRequest,
}

impl Request for Connect {
    type Reply = Route;

    fn run(self, context: Context<'_>) -> Result<Route> {
        let request = self.request;
        let Backend {
            service,
            instance: target,
            http,
            caller,
        } = context.store.private_destination(&request)?;
        verify_source(
            context.root,
            &context.store.find_instance(request.instance)?,
            &request,
        )?;
        let config: SupervisorConfig =
            capsid_host::read_json(&context.root.attempt(target.attempt).supervisor())?;
        if config.instance != target.id || config.attempt != target.attempt {
            return Err(Error::conflict("private backend attempt changed"));
        }
        Ok(Route {
            service,
            attempt: target.attempt,
            port: request.port,
            channel: Channel::of(context.root, &config.launch()),
            http,
            caller,
        })
    }
}

pub(crate) struct Create {
    pub request_id: RequestId,
    pub spec: NetworkSpec,
}

impl Request for Create {
    type Reply = Network;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Network> {
        let network = context
            .store
            .create_private_network(self.request_id, Valid::create(self.spec)?)?;
        context
            .worker
            .update_private_networks(context.store.all_private_networks()?);
        Ok(network)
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
        let network = context
            .store
            .remove_private_network(&self.target, self.request_id)?;
        context
            .worker
            .update_private_networks(context.store.all_private_networks()?);
        Ok(network)
    }
}
