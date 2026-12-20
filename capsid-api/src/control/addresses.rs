use capsid_cluster::Reported;
use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    Name, Valid,
    drain::Inspection as Drain,
    edge::addresses::{AddressInspection, PutAddress, SharedAddress},
};

pub(crate) struct Put {
    pub name: Name,

    pub wanted: PutAddress,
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

pub(crate) struct Remove {
    pub target: String,
}

impl Request for Remove {
    type Reply = SharedAddress;

    fn run(self, context: Context<'_>) -> Result<SharedAddress> {
        Ok(context.store.remove_address(&self.target)?)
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

pub(crate) struct Inspect {
    pub target: String,
}

impl Request for Inspect {
    type Reply = AddressInspection;

    fn run(self, context: Context<'_>) -> Result<AddressInspection> {
        let address = context.store.find_address(&self.target)?;
        Ok(Reported::load(context.root, context.store)?
            .addresses(context.store)?
            .inspect(&address))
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
