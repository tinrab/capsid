use std::time::Duration;

use capsid_error::{Error, Result};
use capsid_model::{InstanceId, Name, RequestId, Runtime};
use capsid_protocol::fs::MAX_DATA_BYTES;
use clap::Parser;
use rmcp::{
    handler::server::wrapper::Parameters,
    model::{CallToolResult, ContentBlock, Extensions},
    tool, tool_router,
};
use serde::Serialize;

use crate::{
    blender::{
        exec::{self, Code, MAX_VIEWS, Reply, VERSION_FILE},
        start::{self, StartArgs},
    },
    instance::{command::Reading, create, files::Files},
    mcp::{Call, QUIET, Tools, files, handle::Handle, input, request_id, text},
    wait::Progress,
};

// A command line for `capsid blender start`, as `RunLine` is for `capsid run`.
#[derive(Parser)]
#[command(no_binary_name = true)]
struct StartLine {
    #[command(flatten)]
    start: StartArgs,
}

#[derive(Serialize)]
pub(crate) struct Started {
    name: Name,

    #[serde(skip_serializing_if = "Option::is_none")]
    blender: Option<String>,

    // Whether the sandbox can be forked and go back to a checkpoint.
    checkpoints: bool,
}

#[tool_router(router = blender_tools, vis = "pub(crate)")]
impl Tools {
    #[tool(
        title = "Start Blender",
        description = "Start Blender without a window in a sandbox of its own, where it stays open for blender_exec. The first start on a server downloads Blender, which can take minutes. Returns its version, and `checkpoints`: whether sandbox_fork and the checkpoint_ tools work on it. It has a network only if the person who set up this server allowed one.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = true
        )
    )]
    async fn blender_start(
        &self,
        Parameters(input): Parameters<input::Blender>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(&extensions, input, Call::start_blender)
            .await
    }

    #[tool(
        title = "Run code in Blender",
        description = "Run Python code in a Blender of blender_start. The scene, variables, and imports stay between calls. Assign what you want back to `result`. Name views in `look` to get pictures of the visible objects after the code, also when it failed; look after each change. Returns `result`, the end of what was printed, `error` with the traceback if it failed, and what the scene holds: the number of objects, the names of the first 50, hidden ones too, and the triangles. `restarted` means that Blender crashed: it has the scene as it was before that code, without variables. Save and export under /work.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = true
        )
    )]
    async fn blender_exec(
        &self,
        Parameters(input): Parameters<input::Script>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(&extensions, input, Call::run_script).await
    }
}

impl Call {
    async fn start_blender(self, input: input::Blender) -> Result<Vec<ContentBlock>> {
        let deadline = self.starts_until(input.wait_ms)?;
        let request_id = request_id(input.request_id.as_deref())?;
        let mut line =
            StartLine::try_parse_from(start_line(input, request_id)).map_err(|error| {
                Error::invalid("the sandbox's settings are invalid").with_source(error)
            })?;
        line.start.egress = self.settings.egress;
        line.start
            .egress_policy
            .clone_from(&self.settings.egress_policy);
        let request = start::prepare(&self.client, line.start, QUIET).await?;
        self.submit(&request).await?;
        self.settle(Handle::Blender(request_id), deadline).await
    }

    pub(crate) async fn started_blender(&self, request: RequestId) -> Result<Progress<Started>> {
        let blender = match self.launched(request).await? {
            Progress::Done(blender) => blender,
            Progress::Pending(status) => return Ok(Progress::Pending(status)),
        };
        // One that already sleeps would have to wake for its version.
        let version = if blender.asleep() {
            None
        } else if create::ready(&blender)? {
            let files = Files::of(&self.client, &blender)?;
            let (version, _) = files.read(VERSION_FILE, 0, MAX_DATA_BYTES).await?;
            Some(String::from_utf8_lossy(&version).into_owned())
        } else {
            return Ok(Progress::Pending("waiting for Blender to open".into()));
        };
        Ok(Progress::Done(Started {
            name: blender.spec.name,
            blender: version,
            checkpoints: blender.spec.runtime == Runtime::Firecracker,
        }))
    }

    async fn run_script(self, input: input::Script) -> Result<Vec<ContentBlock>> {
        let deadline = self.starts_until(input.wait_ms)?;
        let request = request_id(input.request_id.as_deref())?;
        let code = Code {
            text: input.code,
            timeout: input
                .timeout_ms
                .map_or(exec::DEFAULT_TIMEOUT, Duration::from_millis),
            look: input.look,
        };
        let blender = self.wake(&input.sandbox).await?;
        exec::start(&self.client, &blender, request, code).await?;
        let handle = Handle::Script {
            blender: blender.id,
            request,
        };
        self.settle(handle, deadline).await
    }

    // The answer of a script that ended, with the pictures it names.
    pub(crate) async fn ran_script(
        &self,
        blender: InstanceId,
        reading: &Reading,
    ) -> Result<Vec<ContentBlock>> {
        let answer = match Reply::of(reading)? {
            Reply::Answer(answer) => answer,
            Reply::Running { running } => {
                let handle = Handle::Script {
                    blender,
                    request: running,
                };
                return Err(Error::conflict(format!(
                    "nothing was done: Blender still runs the code of {handle}; wait for that \
                     handle, or cancel it"
                )));
            }
        };
        let files = Files {
            client: &self.client,
            target: blender.to_string().parse()?,
            attempt: None,
        };
        let mut content = vec![text(&answer)?];
        for picture in answer.pictures.iter().take(MAX_VIEWS) {
            match files::picture(&files, &picture.path).await {
                Ok(picture) => content.push(picture),
                // The sandbox keeps only the last ones.
                Err(error) if error.is_not_found() => {}
                Err(error) => return Err(error),
            }
        }
        Ok(content)
    }
}

fn start_line(input: input::Blender, request_id: RequestId) -> Vec<String> {
    let mut line = vec![format!("--request-id={request_id}")];
    line.extend(input.cpus.map(|cpus| format!("--cpus={cpus}")));
    line.extend(input.memory_mib.map(|mib| format!("--memory-mib={mib}")));
    line.extend(["--".to_owned(), input.name]);
    line
}
