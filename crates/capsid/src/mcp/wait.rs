use std::time::Duration;

use capsid_core::{
    millis,
    units::{KIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_model::{InstanceId, RequestId};
use capsid_protocol::{Signal, session::BUFFER_BYTES};
use rmcp::{
    handler::server::wrapper::Parameters,
    model::{CallToolResult, ContentBlock, Extensions},
    tool, tool_router,
};
use serde::Serialize;
use serde_json::json;
use tokio::time::Instant;

use crate::{
    browser::driver::Answer,
    instance::{
        self,
        command::{self, Reading},
    },
    mcp::{Call, Tools, handle::Handle, input, text},
    wait::{self, Progress},
};

// Claude Code and ChatGPT give a request over HTTP 60 seconds to answer.
const MAX_WAIT_TIMEOUT: Duration = Duration::from_secs(45);

// Short work is done by then, and one call is enough for it.
const START_WAIT_TIMEOUT: Duration = Duration::from_secs(30);

// How long a cancelled command has after each signal.
const CANCEL_TIMEOUT: Duration = Duration::from_secs(10);

// What a model gets of each stream of a command: the end, where errors and
// results are.
const KEPT_BYTES: usize = bytes_usize(32 * KIB);

// What a tool answers with while the work goes on.
#[derive(Serialize)]
struct Running<T> {
    running: bool,

    handle: String,

    #[serde(flatten)]
    so_far: T,
}

#[derive(Serialize)]
struct Status<'a> {
    status: &'a str,
}

#[derive(Serialize)]
struct Asked {
    // Whether someone clicked Done in time.
    done: bool,
}

fn waiting(handle: Handle, status: &str) -> Result<Vec<ContentBlock>> {
    running(handle, Status { status })
}

fn running<T: Serialize>(handle: Handle, so_far: T) -> Result<Vec<ContentBlock>> {
    let answer = Running {
        running: true,
        handle: handle.to_string(),
        so_far,
    };
    Ok(vec![text(&answer)?])
}

#[tool_router(router = wait_tools, vis = "pub(crate)")]
impl Tools {
    #[tool(
        title = "Wait",
        description = "Wait for what another call started and returned a handle for. Returns that call's result, or a handle again if there is none within wait_ms; then call this again, or do something else first. A command's output is what it wrote since the handle was returned; code in a browser or in Blender returns what it printed only at the end.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn wait(
        &self,
        Parameters(input): Parameters<input::Wait>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(&extensions, input, Call::wait).await
    }

    #[tool(
        title = "Cancel",
        description = "End what a handle names: a command, code in a browser or in Blender, a question on a screen, the build of an image, or a sandbox that hasn't started yet. Returns the result it ended with. Stops, removals, checkpoints, restores, forks, and commits can't be cancelled.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn cancel(
        &self,
        Parameters(input): Parameters<input::Cancel>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(&extensions, input, Call::cancel).await
    }
}

impl Call {
    // Until when this call waits for what it starts.
    pub(crate) fn starts_until(&self, wait_ms: Option<u64>) -> Result<Instant> {
        self.waits_until(wait_ms, START_WAIT_TIMEOUT)
    }

    fn waits_until(&self, wait_ms: Option<u64>, usual: Duration) -> Result<Instant> {
        let wait = wait_ms.map_or(usual, Duration::from_millis);
        if wait > MAX_WAIT_TIMEOUT {
            return Err(Error::invalid(format!(
                "wait_ms is at most {}; call wait again for longer",
                millis(MAX_WAIT_TIMEOUT)
            )));
        }
        Ok(self.started + wait)
    }

    async fn wait(self, input: input::Wait) -> Result<Vec<ContentBlock>> {
        let deadline = self.waits_until(input.wait_ms, MAX_WAIT_TIMEOUT)?;
        let handle: Handle = input.handle.parse()?;
        if let Some((sandbox, _)) = handle.command() {
            self.wake(&sandbox.to_string()).await?;
        }
        self.settle(handle, deadline).await
    }

    async fn cancel(self, input: input::Cancel) -> Result<Vec<ContentBlock>> {
        let handle: Handle = input.handle.parse()?;
        if let Some((sandbox, request)) = handle.command() {
            self.wake(&sandbox.to_string()).await?;
            self.end(sandbox, request).await?;
            return self.settle(handle, Instant::now()).await;
        }

        match handle {
            Handle::Run(request) | Handle::Browser(request) | Handle::Blender(request) => {
                instance::cancel_run(&self.client, request).await?;
                Ok(vec![text(&json!({ "cancelled": true }))?])
            }
            Handle::Build(request) => self.cancel_build(request).await,
            _ => Err(Error::invalid(
                "stops, removals, checkpoints, restores, forks, and commits can't be cancelled",
            )),
        }
    }

    // Asks a command to end, and then makes it.
    async fn end(&self, sandbox: InstanceId, request: RequestId) -> Result<()> {
        for signal in [Signal::TERM, Signal::KILL] {
            command::signal(&self.client, sandbox, request, signal).await?;
            let deadline = Instant::now() + CANCEL_TIMEOUT;
            let reading = command::read(&self.client, sandbox, request, 0, 0, deadline).await?;
            if reading.exit.is_some() {
                break;
            }
        }
        Ok(())
    }

    // Answers with the result of what `handle` names, or with a handle to go on
    // waiting with if there is none by the deadline.
    pub(crate) async fn settle(
        &self,
        handle: Handle,
        deadline: Instant,
    ) -> Result<Vec<ContentBlock>> {
        match handle {
            Handle::Command {
                sandbox,
                request,
                offset,
            } => {
                let reading =
                    command::read(&self.client, sandbox, request, offset, KEPT_BYTES, deadline)
                        .await?;
                if reading.exit.is_some() {
                    return Ok(vec![text(&reading)?]);
                }

                let handle = Handle::Command {
                    sandbox,
                    request,
                    offset: reading.next,
                };
                running(handle, reading)
            }
            Handle::Run(request) => {
                self.follow(handle, deadline, async || self.started_run(request).await)
                    .await
            }
            Handle::Browser(request) => {
                self.follow(handle, deadline, async || {
                    self.started_browser(request).await
                })
                .await
            }
            Handle::Blender(request) => {
                self.follow(handle, deadline, async || {
                    self.started_blender(request).await
                })
                .await
            }
            Handle::Change(operation) => {
                self.follow(handle, deadline, async || self.changed(operation).await)
                    .await
            }
            Handle::Checkpoint(checkpoint) => {
                self.follow(handle, deadline, async || {
                    self.settled_checkpoint(checkpoint).await
                })
                .await
            }
            Handle::Restore {
                checkpoint,
                operation,
            } => {
                self.follow(handle, deadline, async || {
                    self.restored(checkpoint, operation).await
                })
                .await
            }
            Handle::Fork(request) => {
                self.follow(handle, deadline, async || self.forked(request).await)
                    .await
            }
            Handle::Commit(request) => {
                self.follow(handle, deadline, async || self.committed(request).await)
                    .await
            }
            Handle::Build(request) => {
                self.follow(handle, deadline, async || self.built(request).await)
                    .await
            }
            Handle::Code {
                browser,
                request,
                picture,
            } => {
                let Some(reading) = self.ended(browser, request, deadline).await? else {
                    return waiting(handle, "running the code");
                };
                self.ran_code(browser, &reading, picture).await
            }
            Handle::Question { browser, request } => {
                let Some(reading) = self.ended(browser, request, deadline).await? else {
                    return waiting(handle, "waiting for the person to click Done");
                };

                let done = Answer::of(&reading)?.done()?;
                Ok(vec![text(&Asked { done })?])
            }
            Handle::Script { blender, request } => {
                let Some(reading) = self.ended(blender, request, deadline).await? else {
                    return waiting(handle, "running the code");
                };
                self.ran_script(blender, &reading).await
            }
        }
    }

    // All that a client in the sandbox printed, if it ended by the deadline.
    async fn ended(
        &self,
        sandbox: InstanceId,
        request: RequestId,
        deadline: Instant,
    ) -> Result<Option<Reading>> {
        let reading =
            command::read(&self.client, sandbox, request, 0, BUFFER_BYTES, deadline).await?;
        Ok(reading.exit.is_some().then_some(reading))
    }

    // Looks at something that Capsid works on until it is done.
    async fn follow<T: Serialize>(
        &self,
        handle: Handle,
        deadline: Instant,
        mut look: impl AsyncFnMut() -> Result<Progress<T>>,
    ) -> Result<Vec<ContentBlock>> {
        let mut status = String::new();
        let left = deadline.saturating_duration_since(Instant::now());
        let done = wait::poll_changes(&self.client, left, async || match look().await? {
            Progress::Done(result) => Ok(Some(result)),
            Progress::Pending(now) => {
                status = now;
                Ok(None)
            }
        })
        .await?;
        match done {
            Some(result) => Ok(vec![text(&result)?]),
            None => waiting(handle, &status),
        }
    }
}
