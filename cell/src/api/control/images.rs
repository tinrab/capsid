use cell_model::{PreparationId, RequestId, TransferId};

use crate::{
    controller::{Context, Request},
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

    fn run(self, Context { images, pulls, .. }: Context<'_>) -> Result<PullOperation> {
        pulls.start(self.request, images)
    }
}

pub(crate) struct PullStatus {
    pub(crate) request_id: RequestId,
}

impl Request for PullStatus {
    type Reply = PullOperation;

    fn run(self, context: Context<'_>) -> Result<PullOperation> {
        context.pulls.get(self.request_id)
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

    fn run(self, context: Context<'_>) -> Result<PruneOperation> {
        let Context {
            store,
            images,
            pruner,
            ..
        } = context;
        pruner.start(self.request, store, images)
    }
}

pub(crate) struct PruneStatus {
    pub(crate) request_id: RequestId,
}

impl Request for PruneStatus {
    type Reply = PruneOperation;

    fn run(self, context: Context<'_>) -> Result<PruneOperation> {
        context.pruner.get(self.request_id)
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

    fn run(self, Context { root, images, .. }: Context<'_>) -> Result<Preparation> {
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

    fn run(self, context: Context<'_>) -> Result<Vec<CatalogEntry>> {
        context.images.list()
    }
}

pub(crate) struct Get {
    pub(crate) name: String,
}

impl Request for Get {
    type Reply = ImageInspection;

    fn run(self, context: Context<'_>) -> Result<ImageInspection> {
        context.images.inspection(&self.name)
    }
}

pub(crate) struct GetPreparation {
    pub(crate) id: PreparationId,
}

impl Request for GetPreparation {
    type Reply = Preparation;

    fn run(self, context: Context<'_>) -> Result<Preparation> {
        context.images.get(self.id)
    }
}
