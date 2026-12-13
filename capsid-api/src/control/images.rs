use std::fs;

use capsid_artifact::ArtifactCache;
use capsid_controller::{Context, Request};
use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_model::{
    PreparationId, ProjectId, RegistryReference, RequestId, Runtime, TransferId,
    access::{Action, Object, ObjectKind, Verb},
    image::{
        AssetImage, CatalogEntry, ImageInspection, ImportRequest, ObjectSpec, Preparation, State,
        prune::{PruneOperation, PruneRequest},
        pull::{PullOperation, PullRequest},
    },
    project,
};
use capsid_preparation::pull::registry_login;
use capsid_protocol::ContentDigest;
use capsid_registry::{Credentials, RegistryClient};
use capsid_store::Scope;

use crate::tokens::Caller;

pub(crate) struct Pull {
    pub request: PullRequest,
}

impl Request for Pull {
    type Reply = PullOperation;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<PullOperation> {
        context.pulls.start(self.request, context.images)
    }
}

pub(crate) struct PullStatus {
    pub request_id: RequestId,
}

impl Request for PullStatus {
    type Reply = PullOperation;

    fn run(self, context: Context<'_>) -> Result<PullOperation> {
        let operation = context.pulls.find(self.request_id)?;
        // Another project's pull reads as missing.
        if let Some(project) = context.store.scope().project()
            && operation.request.project.unwrap_or(ProjectId::DEFAULT) != project
        {
            return Err(Error::not_found("registry pull not found"));
        }

        Ok(operation)
    }
}

pub(crate) struct Prune {
    pub request: PruneRequest,
}

impl Request for Prune {
    type Reply = PruneOperation;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    // The cache is shared, so a prune protects what every project uses,
    // whichever project the cluster admin selected.
    fn run(self, context: Context<'_>) -> Result<PruneOperation> {
        context.store.set_scope(Scope::All);
        context
            .pruner
            .start(self.request, context.store, context.images)
    }
}

pub(crate) struct PruneStatus {
    pub request_id: RequestId,
}

impl Request for PruneStatus {
    type Reply = PruneOperation;

    fn run(self, context: Context<'_>) -> Result<PruneOperation> {
        context.pruner.find(self.request_id)
    }
}

pub(crate) struct Import {
    pub request: ImportRequest,

    pub transfer: TransferId,
}

impl Request for Import {
    type Reply = Preparation;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    // A digest alone grants nothing: the archive must be in the caller's own
    // transfer.
    fn run(self, context: Context<'_>) -> Result<Preparation> {
        let cache = ArtifactCache::open(context.root);
        let archive = &self.request.archive;
        let Some(metadata) = fs::metadata(context.root.artifact(archive)).ignore_not_found()?
        else {
            return Err(not_uploaded());
        };
        let object = ObjectSpec {
            digest: archive.clone(),
            bytes: metadata.len(),
        };
        if !cache.transfer_holds(self.transfer, &[object])? {
            return Err(not_uploaded());
        }

        let mut guard = cache.try_lock()?;
        let job = context
            .images
            .import(context.store.project(), self.request)?;
        guard.consume(self.transfer)?;
        Ok(job)
    }
}

fn not_uploaded() -> Error {
    Error::not_found("upload the image archive in this transfer before importing it")
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<CatalogEntry>;

    fn run(self, context: Context<'_>) -> Result<Vec<CatalogEntry>> {
        let lineage = context
            .store
            .scope()
            .project()
            .map(|project| context.store.lineage(project))
            .transpose()?;
        context.images.list(lineage.as_ref())
    }
}

// Shares a name of the selected project; sharing with every project takes
// `image.write` on the cluster.
pub(crate) struct Share {
    pub caller: Caller,

    pub name: String,

    pub share: project::Share,
}

impl Request for Share {
    type Reply = ImageInspection;

    fn run(self, context: Context<'_>) -> Result<ImageInspection> {
        if self.share == project::Share::Cluster {
            let write = Action::new(ObjectKind::Image, Verb::Write);
            self.caller
                .require(context.store, write, &Object::cluster(), None, context.wall)?;
        }

        let project = context.store.project();
        context.images.share(project, &self.name, self.share)?;
        let lineage = context.store.lineage(project)?;
        context.images.inspection(&lineage, &self.name)
    }
}

pub(crate) struct Get {
    pub name: String,
}

impl Request for Get {
    type Reply = ImageInspection;

    fn run(self, context: Context<'_>) -> Result<ImageInspection> {
        let lineage = context.store.lineage(context.store.project())?;
        context.images.inspection(&lineage, &self.name)
    }
}

pub(crate) struct GetPreparation {
    pub id: PreparationId,
}

impl Request for GetPreparation {
    type Reply = Preparation;

    fn run(self, context: Context<'_>) -> Result<Preparation> {
        // The caller sees a preparation only through a name its project sees.
        if let Some(project) = context.store.scope().project()
            && !context
                .images
                .holds(&context.store.lineage(project)?, self.id)?
        {
            return Err(Error::not_found("image preparation not found"));
        }
        context.images.find(self.id)
    }
}

// The source archive of a ready image the project sees by name, which an
// export sends.
pub(crate) struct Archive {
    pub name: String,
}

pub(crate) struct ArchiveSource {
    pub archive: ObjectSpec,

    pub reference: Option<String>,

    pub manifest: ContentDigest,
}

impl Request for Archive {
    type Reply = ArchiveSource;

    fn run(self, context: Context<'_>) -> Result<ArchiveSource> {
        archive_source(&context, &self.name)
    }
}

// An image's source archive with the registry client and the project's
// login that upload it.
// The image `capsid build` runs, prepared in the caller's project from the
// daemon's assets on first use.
pub(crate) struct BuildImage {
    pub request_id: RequestId,
}

impl Request for BuildImage {
    type Reply = Preparation;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Preparation> {
        Ok(context.images.asset_image(
            AssetImage::Build,
            context.store.project(),
            Runtime::Firecracker,
            self.request_id,
        )?)
    }
}

pub(crate) struct Push {
    pub name: String,

    pub reference: RegistryReference,
}

pub(crate) struct PushSource {
    pub source: ArchiveSource,

    pub client: RegistryClient,

    pub credentials: Option<Credentials>,
}

impl Request for Push {
    type Reply = PushSource;

    fn run(self, context: Context<'_>) -> Result<PushSource> {
        let source = archive_source(&context, &self.name)?;
        let credentials = registry_login(
            context.store,
            context.keyring,
            context.store.project(),
            &self.reference,
        )?;
        Ok(PushSource {
            source,
            client: context.pulls.client(),
            credentials,
        })
    }
}

fn archive_source(context: &Context<'_>, name: &str) -> Result<ArchiveSource> {
    let lineage = context.store.lineage(context.store.project())?;
    let preparation = context.images.inspection(&lineage, name)?.entry.preparation;
    let State::Ready { image, .. } = &preparation.state else {
        return Err(Error::conflict("the image is not ready"));
    };
    let digest = preparation.request.archive.clone();
    let Some(metadata) = fs::metadata(context.root.artifact(&digest)).ignore_not_found()? else {
        return Err(Error::conflict(
            "the cache no longer holds the image's source archive; pull or import it again",
        ));
    };
    Ok(ArchiveSource {
        archive: ObjectSpec {
            digest,
            bytes: metadata.len(),
        },
        reference: preparation.request.reference.clone(),
        manifest: image.manifest.clone(),
    })
}
