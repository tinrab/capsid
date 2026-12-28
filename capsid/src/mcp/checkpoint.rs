use capsid_error::Result;
use capsid_model::{
    CheckpointId, IdempotentRequest, OperationId,
    api::route,
    checkpoint::{Checkpoint, CreateRequest, RestoreReply},
};
use rmcp::{
    handler::server::wrapper::Parameters,
    model::{CallToolResult, ContentBlock, Extensions},
    tool, tool_router,
};
use serde_json::{Value, json};

use crate::{
    checkpoint,
    mcp::{Call, Tools, handle::Handle, input, request_id, sandbox::fork_names},
    wait::Progress,
};

#[tool_router(router = checkpoint_tools, vis = "pub(crate)")]
impl Tools {
    #[tool(
        title = "Capture a checkpoint",
        description = "Capture a running sandbox's processes, memory, and files as a checkpoint. The sandbox pauses for the capture and keeps running, unless keep_running is false, which stops it. Returns the checkpoint's ID.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn checkpoint_create(
        &self,
        Parameters(input): Parameters<input::Capture>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(&extensions, input, Call::capture).await
    }

    #[tool(
        title = "List checkpoints",
        description = "List the project's checkpoints, with the sandbox each was taken of.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn checkpoint_list(&self, extensions: Extensions) -> CallToolResult {
        self.answer(&extensions, (), Call::list_checkpoints).await
    }

    #[tool(
        title = "Go back to a checkpoint",
        description = "Take the checkpoint's sandbox back to the checkpoint, stopping it first if it runs: whatever it did since is lost, and it runs again from that point.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn checkpoint_restore(
        &self,
        Parameters(input): Parameters<input::Checkpoint>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(&extensions, input, Call::restore).await
    }

    #[tool(
        title = "Fork a checkpoint",
        description = "Start new sandboxes from a checkpoint, each with its processes, memory, and files. Returns their names.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn checkpoint_fork(
        &self,
        Parameters(input): Parameters<input::CheckpointFork>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(&extensions, input, Call::fork_checkpoint)
            .await
    }

    #[tool(
        title = "Remove a checkpoint",
        description = "Remove a checkpoint. The sandboxes started from it are not affected.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn checkpoint_remove(
        &self,
        Parameters(input): Parameters<input::Checkpoint>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(&extensions, input, Call::discard).await
    }
}

impl Call {
    async fn capture(self, input: input::Capture) -> Result<Vec<ContentBlock>> {
        let deadline = self.starts_until(input.wait_ms)?;
        let request = CreateRequest {
            request_id: request_id(input.request_id.as_deref())?,
            instance: input.sandbox,
            name: input.name,
            keep_running: input.keep_running.unwrap_or(true),
            page_cache: None,
        };
        let record: Checkpoint = self.client.post(route::CHECKPOINTS, &request).await?;
        self.settle(Handle::Checkpoint(record.id), deadline).await
    }

    async fn list_checkpoints(self, (): ()) -> Result<Vec<Value>> {
        let records: Vec<Checkpoint> = self.client.list(route::CHECKPOINTS).await?;
        Ok(records.iter().map(summary).collect())
    }

    async fn restore(self, input: input::Checkpoint) -> Result<Vec<ContentBlock>> {
        let deadline = self.starts_until(input.wait_ms)?;
        let request = IdempotentRequest {
            request_id: request_id(input.request_id.as_deref())?,
        };
        let route = route::checkpoint_restore(&input.checkpoint);
        let reply: RestoreReply = self.client.post(&route, &request).await?;
        let handle = Handle::Restore {
            checkpoint: reply.checkpoint.id,
            operation: reply.operation.id,
        };
        self.settle(handle, deadline).await
    }

    async fn discard(self, input: input::Checkpoint) -> Result<Vec<ContentBlock>> {
        let deadline = self.starts_until(input.wait_ms)?;
        let request = IdempotentRequest {
            request_id: request_id(input.request_id.as_deref())?,
        };
        let route = route::checkpoint_remove(&input.checkpoint);
        let record: Checkpoint = self.client.post(&route, &request).await?;
        self.settle(Handle::Checkpoint(record.id), deadline).await
    }

    async fn fork_checkpoint(self, input: input::CheckpointFork) -> Result<Vec<ContentBlock>> {
        let deadline = self.starts_until(input.wait_ms)?;
        let request_id = request_id(input.request_id.as_deref())?;
        let record: Checkpoint = self
            .client
            .get(&route::checkpoint(&input.checkpoint))
            .await?;
        let source = record.name.as_deref().unwrap_or("fork");
        let names = fork_names(source, input.count, request_id)?;
        let route = route::checkpoint_fork(record.id);
        self.fork(&route, names, request_id, deadline).await
    }

    pub(crate) async fn settled_checkpoint(
        &self,
        checkpoint: CheckpointId,
    ) -> Result<Progress<Value>> {
        let record = self.client.get(&route::checkpoint(checkpoint)).await?;
        Ok(match checkpoint::progress(record)? {
            Progress::Done(record) => Progress::Done(summary(&record)),
            Progress::Pending(reason) => Progress::Pending(reason),
        })
    }

    pub(crate) async fn restored(
        &self,
        checkpoint: CheckpointId,
        operation: OperationId,
    ) -> Result<Progress<Value>> {
        let reply = RestoreReply {
            checkpoint: self.client.get(&route::checkpoint(checkpoint)).await?,
            operation: self.client.get(&route::operation(operation)).await?,
        };
        Ok(match checkpoint::restored(reply)? {
            Some(reply) => Progress::Done(json!({
                "id": reply.operation.instance,
                "attempt": reply.operation.attempt,
            })),
            None => Progress::Pending("waiting for the sandbox to run from the checkpoint".into()),
        })
    }
}

fn summary(record: &Checkpoint) -> Value {
    json!({
        "id": record.id,
        "name": record.name,
        "sandbox": record.instance,
        "state": record.state.kind().as_str(),
    })
}
