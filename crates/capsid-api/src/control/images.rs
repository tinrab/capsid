use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    ProjectId, RequestId,
    access::{Action, Object, ObjectKind, Verb},
    image::{
        Image,
        request::{ImageOperation, ImageRequest},
        steps::{StepImage, StepTarget},
        version::{
            ImageHistory, ImageInspection, ImageList, NamedImage, Origin, PruneRequest,
            RemoveRequest, RemovedImages, RollbackRequest, ShareRequest, TagRequest, Tagged,
            validate_name,
        },
    },
    project,
};
use capsid_protocol::ContentDigest;

use crate::tokens::Caller;

// The project whose archives a caller uploads.
pub(crate) struct Project;

impl Request for Project {
    type Reply = ProjectId;

    fn run(self, context: Context<'_>) -> Result<ProjectId> {
        Ok(context.store.project())
    }
}

pub(crate) struct Start {
    pub request: ImageRequest,
}

impl Request for Start {
    type Reply = ImageOperation;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<ImageOperation> {
        context.images.start(context.store, self.request)
    }
}

pub(crate) struct Status {
    pub id: RequestId,
}

impl Request for Status {
    type Reply = ImageOperation;

    fn run(self, context: Context<'_>) -> Result<ImageOperation> {
        context.images.find(context.store, self.id)
    }
}

pub(crate) struct List;

impl Request for List {
    type Reply = ImageList;

    fn run(self, context: Context<'_>) -> Result<ImageList> {
        Ok(ImageList {
            images: context.store.list_images()?,
            requests: context.images.list(context.store.scope()),
        })
    }
}

pub(crate) struct Get {
    pub image: String,
}

impl Request for Get {
    type Reply = ImageInspection;

    fn run(self, context: Context<'_>) -> Result<ImageInspection> {
        Ok(context.store.find_image(&self.image)?)
    }
}

pub(crate) struct History {
    pub name: String,
}

impl Request for History {
    type Reply = ImageHistory;

    fn run(self, context: Context<'_>) -> Result<ImageHistory> {
        Ok(context.store.image_history(&self.name)?)
    }
}

// The version that a request under this ID made before.
pub(crate) struct Made {
    pub request_id: RequestId,

    pub name: String,
}

impl Request for Made {
    type Reply = Option<Tagged>;

    fn run(self, context: Context<'_>) -> Result<Option<Tagged>> {
        validate_name(&self.name)?;
        Ok(context
            .store
            .find_image_receipt(self.request_id, Some(&self.name))?)
    }
}

// Adds an image whose blobs are stored.
pub(crate) struct Add {
    pub request_id: RequestId,

    pub name: String,

    pub image: Image,

    pub origin: Origin,
}

impl Request for Add {
    type Reply = Tagged;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Tagged> {
        Ok(context.store.add_image_version(
            self.request_id,
            &self.name,
            &self.image,
            self.origin,
            context.wall,
        )?)
    }
}

pub(crate) struct GetStep {
    pub key: ContentDigest,
}

impl Request for GetStep {
    type Reply = StepImage;

    fn run(self, context: Context<'_>) -> Result<StepImage> {
        context
            .store
            .use_image_step(&self.key, context.wall)?
            .ok_or_else(|| Error::not_found(format!("the project has no step {}", self.key)))
    }
}

// Keeps what a step made, whose blobs are stored.
pub(crate) struct AddStep {
    pub step: StepTarget,

    pub image: Image,
}

impl Request for AddStep {
    type Reply = StepImage;

    fn run(self, context: Context<'_>) -> Result<StepImage> {
        Ok(context
            .store
            .add_image_step(&self.step, &self.image, context.wall)?)
    }
}

// Shares a name of the selected project; sharing with every project takes
// `image.write` on the cluster.
pub(crate) struct Share {
    pub caller: Caller,

    pub request: ShareRequest,
}

impl Request for Share {
    type Reply = NamedImage;

    fn run(self, context: Context<'_>) -> Result<NamedImage> {
        let ShareRequest { name, share } = self.request;
        if share == project::Share::Cluster {
            let write = Action::new(ObjectKind::Image, Verb::Write);
            self.caller
                .require(context.store, write, &Object::cluster(), None, context.wall)?;
        }
        Ok(context.store.share_image(&name, share)?)
    }
}

pub(crate) struct Tag {
    pub request: TagRequest,
}

impl Request for Tag {
    type Reply = Tagged;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Tagged> {
        Ok(context.store.tag_image(&self.request, context.wall)?)
    }
}

pub(crate) struct Rollback {
    pub request: RollbackRequest,
}

impl Request for Rollback {
    type Reply = Tagged;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Tagged> {
        Ok(context.store.rollback_image(&self.request, context.wall)?)
    }
}

pub(crate) struct Remove {
    pub request: RemoveRequest,
}

impl Request for Remove {
    type Reply = RemovedImages;

    fn run(self, context: Context<'_>) -> Result<RemovedImages> {
        Ok(context.store.remove_image(&self.request.image)?)
    }
}

pub(crate) struct Prune {
    pub request: PruneRequest,
}

impl Request for Prune {
    type Reply = RemovedImages;

    fn run(self, context: Context<'_>) -> Result<RemovedImages> {
        Ok(context
            .store
            .prune_images(self.request.unused_for_ms, context.wall)?)
    }
}
