use capsid_host::StateLayout;
use capsid_model::{
    RequestId, Valid,
    private_network::{ConnectRequest, Inspection, Network, NetworkSpec},
};
use capsid_store::Backend;
use capsid_vmm::Channel;

use crate::{
    controller::{Context, Request},
    error::{Error, Result},
    private_network::{Route, verify_source},
    supervisor::SupervisorConfig,
};

pub(crate) struct Connect {
    pub(crate) request: ConnectRequest,
}

impl Request for Connect {
    type Reply = Route;

    fn run(self, Context { root, store, .. }: Context<'_>) -> Result<Route> {
        let request = self.request;
        let Backend {
            service,
            instance: target,
        } = store.private_destination(&request, None)?;
        verify_source(root, &store.find_instance(request.instance)?, &request)?;
        let config: SupervisorConfig =
            capsid_host::read_json(&root.attempt(target.attempt).supervisor())?;
        if config.instance != target.id || config.attempt != target.attempt {
            return Err(Error::conflict("private backend attempt changed"));
        }
        Ok(Route {
            service,
            attempt: target.attempt,
            port: request.port,
            channel: Channel::of(root, &config.launch()),
        })
    }
}

pub(crate) struct Create {
    pub(crate) request_id: RequestId,
    pub(crate) spec: Valid<NetworkSpec>,
}

impl Request for Create {
    type Reply = Network;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, Context { worker, store, .. }: Context<'_>) -> Result<Network> {
        let network = store.create_private_network(self.request_id, self.spec)?;
        worker.update_private_networks(store.list_private_networks()?);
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
    pub(crate) target: String,
}

impl Request for Get {
    type Reply = Network;

    fn run(self, context: Context<'_>) -> Result<Network> {
        Ok(context.store.find_private_network(&self.target)?)
    }
}

pub(crate) struct Status {
    pub(crate) target: String,
}

impl Request for Status {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        Ok(context.store.inspect_private_network(&self.target)?)
    }
}

pub(crate) struct Remove {
    pub(crate) target: String,

    pub(crate) request_id: RequestId,
}

impl Request for Remove {
    type Reply = Network;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, Context { worker, store, .. }: Context<'_>) -> Result<Network> {
        let network = store.remove_private_network(&self.target, self.request_id)?;
        worker.update_private_networks(store.list_private_networks()?);
        Ok(network)
    }
}
