use capsid_core::IgnoreNotFound as _;
use capsid_error::{Error, Result};
use capsid_model::{
    RequestId, Selector,
    api::{CommitRequest, route},
    image::{
        build::{Build, BuildRequest, State},
        request::{self, ImageOperation},
        version::{ImageList, Tagged},
    },
};
use rmcp::{
    handler::server::wrapper::Parameters,
    model::{CallToolResult, ContentBlock, Extensions},
    tool, tool_router,
};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::time::Instant;

use crate::{
    build::Files,
    image::{builds, stage},
    mcp::{Call, QUIET, Tools, handle::Handle, input, request_id, text},
    runtime,
    wait::Progress,
};

#[derive(Serialize)]
pub(crate) struct Made {
    // What sandbox_run takes.
    image: String,
}

impl From<Tagged> for Made {
    fn from(image: Tagged) -> Self {
        Self {
            image: image.to_string(),
        }
    }
}

#[tool_router(router = image_tools, vis = "pub(crate)")]
impl Tools {
    #[tool(
        title = "List images",
        description = "List the images that the project has, each with its current version. sandbox_run starts a sandbox from any of them by its name.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn image_list(&self, extensions: Extensions) -> CallToolResult {
        self.answer(&extensions, (), Call::list_images).await
    }

    #[tool(
        title = "Make an image of a sandbox",
        description = "Make an image of a sandbox's files, for example after you installed programs in it. Sandboxes that you start from the image have them too. The image has no memory or processes, which a checkpoint has, and it runs what the image that the sandbox was started from runs. The sandbox pauses for a moment and keeps running. Returns the image with its version.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn image_commit(
        &self,
        Parameters(input): Parameters<input::Commit>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(&extensions, input, Call::commit_image)
            .await
    }

    #[tool(
        title = "Build an image",
        description = "Build an image from the text of a Dockerfile. There is no build context, so COPY and ADD can only take files of other stages, of other images, and of URLs; write small files with a heredoc. To build a directory on your own machine, run `capsid build` in your shell instead. FROM takes images of registries, not the project's own. Steps that didn't change since the last build come from a cache. Returns the image with its version, or the end of the output if the build failed. It needs a network, which only the person who set up this server can allow.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = true
        )
    )]
    async fn image_build(
        &self,
        Parameters(input): Parameters<input::Build>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(&extensions, input, Call::build_image)
            .await
    }
}

impl Call {
    async fn list_images(self, (): ()) -> Result<Vec<Value>> {
        let list: ImageList = self.client.get(route::IMAGES).await?;
        Ok(list
            .images
            .iter()
            .map(|image| {
                json!({
                    "image": image.tagged().to_string(),
                    "from": image.current.origin.to_string(),
                    "bytes": image.current.bytes,
                    "created_at": image.current.created_at,
                })
            })
            .collect())
    }

    async fn commit_image(self, input: input::Commit) -> Result<Vec<ContentBlock>> {
        self.check_image_name(&input.name)?;
        let deadline = self.starts_until(input.wait_ms)?;
        let request = CommitRequest {
            request_id: request_id(input.request_id.as_deref())?,
            name: input.name,
            base_process: true,
        };
        self.wake(&input.sandbox).await?;
        let route = route::instance_commit(&Selector::create(input.sandbox)?);
        let _: ImageOperation = self.client.post(&route, &request).await?;
        self.settle(Handle::Commit(request.request_id), deadline)
            .await
    }

    pub(crate) async fn committed(&self, request: RequestId) -> Result<Progress<Made>> {
        let path = route::image_request(request);
        let found = self.client.get(&path).await.ignore_not_found()?;
        // Only the leader that took the request knows it.
        let operation: ImageOperation = found.ok_or_else(|| {
            Error::not_found(
                "the controller that made this image restarted; look for the image with image_list, or call image_commit again",
            )
        })?;
        match operation.state {
            request::State::Ready { image } => Ok(Progress::Done(image.into())),
            request::State::Failed { category, reason } => Err(Error::failure(category, reason)),
            state => Ok(Progress::Pending(stage(&state))),
        }
    }

    async fn build_image(self, input: input::Build) -> Result<Vec<ContentBlock>> {
        self.require_network("a build")?;
        self.check_image_name(&input.name)?;
        let deadline = self.starts_until(input.wait_ms)?;
        let request_id = request_id(input.request_id.as_deref())?;
        let egress = self.settings.egress.clone().without_secrets().choice()?;
        let runtime = runtime::choose(&self.client, None, false).await?;
        let mut request = BuildRequest {
            request_id,
            egress: egress.unwrap_or_default(),
            ..BuildRequest::new(input.name, runtime)
        };
        Files::alone(input.dockerfile.as_bytes())?
            .send(&self.client, &mut request, QUIET)
            .await?;
        let _: Build = self.client.post(route::IMAGE_BUILDS, &request).await?;
        self.settle(Handle::Build(request_id), deadline).await
    }

    pub(crate) async fn built(&self, request: RequestId) -> Result<Progress<Made>> {
        let build: Build = self.client.get(&route::image_build(request)).await?;
        match build.state {
            State::Built { image } => Ok(Progress::Done(image.into())),
            State::Failed {
                category,
                reason,
                output,
            } => Err(Error::failure(category, output.unwrap_or(reason))),
            State::Cancelled => Err(Error::conflict("the build was cancelled")),
            state => Ok(Progress::Pending(builds::describe(&state))),
        }
    }

    // One whose image is made already answers with it.
    pub(crate) async fn cancel_build(&self, request: RequestId) -> Result<Vec<ContentBlock>> {
        let build: Build = self
            .client
            .post(&route::image_build_cancel(request), &())
            .await?;
        if matches!(build.state, State::Cancelled) {
            return Ok(vec![text(&json!({ "cancelled": true }))?]);
        }
        self.settle(Handle::Build(request), Instant::now()).await
    }

    // Keeps the names that people and deploys use out of the tools' reach.
    fn check_image_name(&self, name: &str) -> Result<()> {
        let prefix = &self.settings.image_prefix;
        if name.starts_with(prefix) {
            return Ok(());
        }
        Err(Error::denied(format!(
            "this server only makes images whose names start with {prefix}, such as {prefix}{name}"
        )))
    }
}
