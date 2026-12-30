use capsid_error::{Error, Result};
use capsid_model::{
    InstanceSpec, Launch, ProjectId, PullPolicy, RegistryReference, RequestId, RunSpec,
    image::{
        AssetImage, Image,
        request::{ImageRequest, Source, State},
    },
    run::RunStage,
};
use capsid_store::Scope;
use capsid_worker::validate_launch;

use crate::Context;

// Where a launch stands in getting its image.
pub enum LaunchImage {
    Ready(Box<Image>),

    Waiting(RunStage),
}

impl Context<'_> {
    // The image that a launch names, as `project` sees it. Nothing if a request
    // has to pull it first, or if it is one of Capsid's own that is still being
    // checked.
    pub fn stored_image(&mut self, project: ProjectId, launch: &Launch) -> Result<Option<Image>> {
        if let Some(asset) = AssetImage::named(&launch.image) {
            return self.images.asset(self.store, asset, self.wall);
        }

        let found = self
            .store
            .in_scope(Scope::Project(project), |store| -> Result<_> {
                let found = store.get_image(&launch.image)?;
                if let Some(found) = &found {
                    store.use_image(found, self.wall)?;
                }
                Ok(found)
            })?;
        if let Some(found) = found {
            return Ok(Some(found.image));
        }

        if launch.pull_policy.unwrap_or_default() == PullPolicy::Never {
            return Err(Error::not_found(format!(
                "the project has no image {}; pull it with capsid pull, or launch it with --pull missing",
                launch.image
            )));
        }

        launch.image.parse::<RegistryReference>().map_err(|error| {
            Error::not_found(format!("the project has no image {}", launch.image))
                .with_source(error)
        })?;
        Ok(None)
    }

    // The same, pulled under `request` if the project doesn't have it.
    pub fn launch_image(
        &mut self,
        project: ProjectId,
        launch: &Launch,
        request: RequestId,
    ) -> Result<LaunchImage> {
        if let Some(image) = self.stored_image(project, launch)? {
            return Ok(LaunchImage::Ready(Box::new(image)));
        }

        if AssetImage::named(&launch.image).is_some() {
            return Ok(LaunchImage::Waiting(RunStage::Checking));
        }

        let pull = ImageRequest {
            request_id: request,
            source: Source::Registry {
                reference: launch.image.parse()?,
            },
        };
        let operation = self.store.in_scope(Scope::Project(project), |store| {
            self.images.start(store, pull)
        })?;
        Ok(LaunchImage::Waiting(match operation.state {
            State::Queued { .. } => RunStage::Queued,
            State::Resolving => RunStage::Resolving,
            State::Transferring => RunStage::Transferring,
            State::Checking => RunStage::Checking,
            State::Ready { image } => {
                let image = self.store.find_image_record(&image.image)?;
                return Ok(LaunchImage::Ready(Box::new(image)));
            }
            State::Failed { category, reason } => {
                return Err(Error::failure(
                    category,
                    format!("the pull of {} failed: {reason}", launch.image),
                ));
            }
        }))
    }

    // The spec of a run whose image has to be there already, as a pool's or a
    // durable class's does.
    pub fn resolve_stored(&mut self, run: &RunSpec) -> Result<InstanceSpec> {
        let launch = Launch {
            pull_policy: Some(PullPolicy::Never),
            ..run.launch.clone()
        };
        let image = self
            .stored_image(self.store.project(), &launch)?
            .ok_or_else(|| {
                Error::busy(format!(
                    "the image {} is still being checked; try again in a moment",
                    launch.image
                ))
            })?;
        let spec = run.resolve(&image)?;
        validate_launch(self.root, &spec)?;
        Ok(spec)
    }
}
