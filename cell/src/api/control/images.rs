use super::{Owners, Request};
use crate::{
    domain::{PreparationId, RequestId, TransferId},
    error::Result,
    preparation::{CatalogEntry, ImageInspection, ImportRequest, Preparation},
    pruning::{PruneOperation, PruneRequest},
    pull::{PullOperation, PullRequest},
    storage::ArtifactCache,
};

pub(crate) struct Pull {
    pub(crate) request: PullRequest,
}

impl Request for Pull {
    type Reply = PullOperation;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, Owners { images, pulls, .. }: Owners<'_>) -> Result<PullOperation> {
        Ok(pulls.start(self.request, images)?)
    }
}

pub(crate) struct PullStatus {
    pub(crate) request_id: RequestId,
}

impl Request for PullStatus {
    type Reply = PullOperation;

    fn run(self, owners: Owners<'_>) -> Result<PullOperation> {
        Ok(owners.pulls.get(self.request_id)?)
    }
}

pub(crate) struct Prune {
    pub(crate) request: PruneRequest,
}

impl Request for Prune {
    type Reply = PruneOperation;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, owners: Owners<'_>) -> Result<PruneOperation> {
        let Owners {
            store,
            images,
            pruner,
            ..
        } = owners;
        Ok(pruner.start(self.request, store, images)?)
    }
}

pub(crate) struct PruneStatus {
    pub(crate) request_id: RequestId,
}

impl Request for PruneStatus {
    type Reply = PruneOperation;

    fn run(self, owners: Owners<'_>) -> Result<PruneOperation> {
        Ok(owners.pruner.get(self.request_id)?)
    }
}

pub(crate) struct Import {
    pub(crate) request: ImportRequest,

    pub(crate) transfer: Option<TransferId>,
}

impl Request for Import {
    type Reply = Preparation;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, Owners { root, images, .. }: Owners<'_>) -> Result<Preparation> {
        let mut guard = ArtifactCache::open(root).try_lock()?;
        let job = images.import(self.request)?;
        if let Some(transfer) = self.transfer {
            guard.consume(transfer)?;
        }
        Ok(job)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<CatalogEntry>;

    fn run(self, owners: Owners<'_>) -> Result<Vec<CatalogEntry>> {
        Ok(owners.images.list()?)
    }
}

pub(crate) struct Get {
    pub(crate) name: String,
}

impl Request for Get {
    type Reply = ImageInspection;

    fn run(self, owners: Owners<'_>) -> Result<ImageInspection> {
        Ok(owners.images.inspection(&self.name)?)
    }
}

pub(crate) struct GetPreparation {
    pub(crate) id: PreparationId,
}

impl Request for GetPreparation {
    type Reply = Preparation;

    fn run(self, owners: Owners<'_>) -> Result<Preparation> {
        Ok(owners.images.get(self.id)?)
    }
}
