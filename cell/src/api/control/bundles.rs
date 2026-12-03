use cell_model::bundle::Bundle;
use cell_protocol::ContentDigest;

use crate::{
    controller::{Context, Request},
    error::Result,
};

pub(crate) struct Record {
    pub(crate) bundle: Bundle,
}

impl Request for Record {
    type Reply = Bundle;

    fn run(self, context: Context<'_>) -> Result<Bundle> {
        context.store.record_bundle(&self.bundle)?;
        Ok(self.bundle)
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
    pub(crate) id: ContentDigest,
}

impl Request for Remove {
    type Reply = ContentDigest;

    fn run(self, context: Context<'_>) -> Result<ContentDigest> {
        context.store.remove_bundle(&self.id)?;
        Ok(self.id)
    }
}
