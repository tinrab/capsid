use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::bundle::{Bundle, Mount};
use capsid_protocol::ContentDigest;

pub(crate) struct Record {
    pub bundle: Bundle,
}

impl Request for Record {
    type Reply = Bundle;

    fn run(self, context: Context<'_>) -> Result<Bundle> {
        context.store.record_bundle(&self.bundle)?;
        Ok(self.bundle)
    }
}

pub(crate) struct Check {
    pub mounts: Vec<Mount>,
}

impl Request for Check {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        Mount::validate_all(&self.mounts)?;
        Ok(context.store.check_bundles(&self.mounts)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Bundle>;

    fn run(self, context: Context<'_>) -> Result<Vec<Bundle>> {
        Ok(context.store.list_bundles()?)
    }
}

pub(crate) struct Remove {
    pub id: ContentDigest,
}

// Whether another project still holds the content.
impl Request for Remove {
    type Reply = bool;

    fn run(self, context: Context<'_>) -> Result<bool> {
        Ok(context.store.remove_bundle(&self.id)?)
    }
}

// Fails unless the project holds the bundle, which a push needs.
pub(crate) struct Held {
    pub id: ContentDigest,
}

impl Request for Held {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        Ok(context.store.check_bundle(&self.id)?)
    }
}
