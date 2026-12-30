use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    Valid,
    offsite::{Offsite, Spec},
};
use capsid_store::OffsiteAccess;

pub(crate) struct Put {
    pub spec: Valid<Spec>,
}

impl Request for Put {
    type Reply = Offsite;

    fn run(self, context: Context<'_>) -> Result<Offsite> {
        Ok(context.store.put_offsite(context.keyring, self.spec)?)
    }
}

pub(crate) struct Get;

impl Request for Get {
    type Reply = Offsite;

    fn run(self, context: Context<'_>) -> Result<Offsite> {
        Ok(context.store.get_offsite(context.keyring)?)
    }
}

pub(crate) struct Remove;

impl Request for Remove {
    type Reply = Offsite;

    fn run(self, context: Context<'_>) -> Result<Offsite> {
        Ok(context.store.remove_offsite(context.keyring)?)
    }
}

pub(crate) struct Start;

impl Request for Start {
    type Reply = Offsite;

    fn run(self, context: Context<'_>) -> Result<Offsite> {
        Ok(context
            .store
            .request_offsite(context.keyring, context.wall)?)
    }
}

pub(crate) struct Open;

impl Request for Open {
    type Reply = OffsiteAccess;

    fn run(self, context: Context<'_>) -> Result<OffsiteAccess> {
        Ok(context.store.open_offsite(context.keyring)?)
    }
}

// Whether a restored cluster still keeps its hands off everything.
pub(crate) struct Held;

impl Request for Held {
    type Reply = bool;

    fn run(self, context: Context<'_>) -> Result<bool> {
        Ok(context.store.held_since()?.is_some())
    }
}
