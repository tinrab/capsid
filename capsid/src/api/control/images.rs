use capsid_model::{PreparationId, ProjectId, RequestId, TransferId};
use capsid_protocol::ContentDigest;

use crate::controller::{Context, Request};
use capsid_preparation::{CatalogEntry, ImageInspection, ImportRequest, Preparation, pruning::{PruneOperation, PruneRequest}, pull::{PullOperation, PullRequest}};
use capsid_artifact::ArtifactCache;
use capsid_error::{Error, Result};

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

    fn run(
        self,
        Context {
            root,
            images,
            store,
            ..
        }: Context<'_>,
    ) -> Result<Preparation> {
        let mut guard = ArtifactCache::open(root).try_lock()?;
        let job = images.import(store.project(), self.request)?;
        if let Some(transfer) = self.transfer {
            guard.consume(transfer)?;
        }
        Ok(job)
    }
}

pub(crate) struct RecordPrepared {
    pub(crate) image: ContentDigest,
}

impl Request for RecordPrepared {
    type Reply = ();

    fn run(self, context: Context<'_>) -> Result<()> {
        Ok(context.store.record_prepared_image(&self.image)?)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<CatalogEntry>;

    fn run(self, context: Context<'_>) -> Result<Vec<CatalogEntry>> {
        context.images.list(context.store.scope())
    }
}

pub(crate) struct Share {
    pub(crate) name: String,

    pub(crate) shared: bool,
}

impl Request for Share {
    type Reply = ImageInspection;

    fn run(self, context: Context<'_>) -> Result<ImageInspection> {
        context.images.share(&self.name, self.shared)?;
        context.images.inspection(ProjectId::DEFAULT, &self.name)
    }
}

pub(crate) struct Get {
    pub(crate) name: String,
}

impl Request for Get {
    type Reply = ImageInspection;

    fn run(self, context: Context<'_>) -> Result<ImageInspection> {
        context
            .images
            .inspection(context.store.project(), &self.name)
    }
}

pub(crate) struct GetPreparation {
    pub(crate) id: PreparationId,
}

impl Request for GetPreparation {
    type Reply = Preparation;

    fn run(self, context: Context<'_>) -> Result<Preparation> {
        // The caller sees a preparation only through a name its project sees.
        if let Some(project) = context.store.scope()
            && !context.images.holds(project, self.id)?
        {
            return Err(Error::not_found("image preparation not found"));
        }
        context.images.get(self.id)
    }
}
