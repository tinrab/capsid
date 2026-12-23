use capsid_cluster::Reported;
use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    Name, Valid,
    drain::Inspection as Drain,
    edge::addresses::{AddressInspection, PutAddressRequest, SharedAddress},
};

pub(crate) struct Put {
    pub name: Name,

    pub wanted: PutAddressRequest,
}

impl Request for Put {
    type Reply = SharedAddress;

    fn run(self, context: Context<'_>) -> Result<SharedAddress> {
        let wanted = Valid::create(self.wanted)?;
        Ok(context
            .store
            .put_address(context.keyring, &self.name, wanted, context.wall)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<AddressInspection>;

    fn run(self, context: Context<'_>) -> Result<Vec<AddressInspection>> {
        Ok(Reported::load(context.root, context.store)?
            .addresses(context.store)?
            .inspections())
    }
}

pub(crate) struct Get {
    pub name: String,
}

impl Request for Get {
    type Reply = AddressInspection;

    fn run(self, context: Context<'_>) -> Result<AddressInspection> {
        let address = context.store.find_address(&self.name)?;
        Ok(Reported::load(context.root, context.store)?
            .addresses(context.store)?
            .inspect(&address))
    }
}

pub(crate) struct Remove {
    pub name: String,
}

impl Request for Remove {
    type Reply = SharedAddress;

    fn run(self, context: Context<'_>) -> Result<SharedAddress> {
        Ok(context.store.remove_address(&self.name)?)
    }
}

// Adds what a drain waits for at the edge, which only the workers' reports
// tell.
pub(crate) fn block(context: &Context<'_>, drain: &mut Drain) -> Result<()> {
    let blockers = Reported::load(context.root, context.store)?
        .addresses(context.store)?
        .blockers(drain.node);
    drain.block(blockers, context.wall);
    Ok(())
}
