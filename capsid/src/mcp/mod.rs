mod browser;
mod input;
pub(crate) mod remote;
mod screen;
mod settings;

use std::{process::ExitCode, sync::Arc, time::Duration};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use capsid_client::Client;
use capsid_core::{
    ErrorReport as _, len_u64, millis,
    units::{KIB, bytes_usize},
    uuid::Uuid,
};
use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, Name, RequestId, Selector,
    api::{FailureBody, route},
    checkpoint::{Checkpoint, CreateRequest, ForkRequest},
    files::{FsOperation, FsReply},
};
use capsid_protocol::fs::{Entry, MAX_DATA_BYTES};
use clap::Parser;
use http::request::Parts;
use rmcp::{
    ServerHandler, ServiceExt as _,
    handler::server::wrapper::Parameters,
    model::{
        CallToolResult, ContentBlock, Extensions, Implementation, ServerCapabilities, ServerConfig,
    },
    tool, tool_handler, tool_router,
    transport::stdio,
};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::{runtime::Handle, sync::Semaphore, task};

use crate::{
    checkpoint::{self, Until},
    cli::parse,
    instance::{
        self, Change,
        command::{self, Finished},
        create::RunArgs,
        files::Files,
    },
    output::Output,
    version::VERSION,
};

pub(crate) use self::settings::Settings;

const INSTRUCTIONS: &str = "\
Capsid runs each sandbox in its own microVM. Start one with sandbox_run, running a command \
that stays up such as [\"sleep\", \"infinity\"], then work in it with sandbox_exec and the \
fs_* tools, which read and change one file at a time. A failed call returns \
{\"failure\": CATEGORY, \"reason\": ...}; not_found, conflict, and invalid_input are worth \
reading before a retry. To try something risky, checkpoint_create first and checkpoint_restore \
after, or sandbox_fork to get copies to try things in parallel. Remove what you started \
with sandbox_remove and checkpoint_remove when you are done.

For the web, browser_start starts a browser in a sandbox of its own. Work in a loop: look, \
act, and look again. browser_run with `return page.locator('body').ariaSnapshot()` says what \
is on the page and what each thing is called, in less than its HTML or a picture; then act \
on it by role and name, as in `await page.getByRole('button', {name: 'Search'}).click()`. \
Use screen_shot and screen_act for what Playwright can't reach, such as a canvas, and for \
any other sandbox with a screen. An idle browser sleeps, and the next call wakes it. \
Before a step you can't take back, checkpoint_create or sandbox_fork the browser: a copy has \
its tabs and sign-ins too. Where a page asks for a sign-in, a code, or a CAPTCHA, ask the \
person to do it on the screen: first tell them where it is, which browser_start returned as \
`screen`, then call browser_ask, which shows them what to do and waits until they click Done. \
Never ask for a password in the conversation.";

// What a model gets of each stream of a command: the end, where errors and
// results are.
const KEPT_BYTES: usize = bytes_usize(64 * KIB);

// Pictures taken at once, each up to 25 MB until it is encoded; others wait.
const MAX_PICTURES: usize = 8;

// Progress of the CLI's helpers goes to stderr unless it's quiet; stdout
// carries the protocol.
const QUIET: Output = Output { json: true };

// A command line for `capsid run`, so a tool starts a sandbox exactly as
// `capsid run -d` would.
#[derive(Parser)]
#[command(no_binary_name = true)]
struct RunLine {
    #[command(flatten)]
    run: RunArgs,
}

// The tools over standard input and output act through the client of the
// CLI that serves them; over HTTP each request brings the client of the
// person who sent it, and its settings in the URL.
#[derive(Clone)]
pub(crate) struct Tools {
    served: Option<(Client, Settings)>,

    pictures: Arc<Semaphore>,
}

impl Default for Tools {
    fn default() -> Self {
        Self {
            served: None,
            pictures: Arc::new(Semaphore::new(MAX_PICTURES)),
        }
    }
}

// One tool call, through the client it acts with.
struct Call {
    client: Client,

    settings: Settings,

    pictures: Arc<Semaphore>,
}

pub(crate) async fn run(client: &Client, settings: Settings) -> Result<ExitCode> {
    let tools = Tools {
        served: Some((client.clone(), settings)),
        ..Tools::default()
    };
    let service = tools
        .serve(stdio())
        .await
        .map_err(|error| Error::internal("the MCP session didn't start").with_source(error))?;
    service
        .waiting()
        .await
        .map_err(|error| Error::internal("the MCP session failed").with_source(error))?;
    Ok(ExitCode::SUCCESS)
}

#[tool_router]
impl Tools {
    #[tool(
        description = "Start a sandbox from an image and wait until it runs. Returns its name, ID, and attempt. Use this before any other sandbox_ or fs_ tool. It has a network only if the person who set up this server allowed one."
    )]
    async fn sandbox_run(
        &self,
        Parameters(input): Parameters<input::Run>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(&extensions, move |call| async move {
            call.run_sandbox(input).await
        })
        .await
    }

    #[tool(description = "List the sandboxes of the project, with their names, IDs, and states.")]
    async fn sandbox_list(&self, extensions: Extensions) -> CallToolResult {
        self.answer(&extensions, move |call| async move {
            call.list_sandboxes().await
        })
        .await
    }

    #[tool(
        description = "Describe one sandbox in full: its launch settings, state, attempt, and worker."
    )]
    async fn sandbox_inspect(
        &self,
        Parameters(input): Parameters<input::Sandbox>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(
            &extensions,
            move |call| async move { call.inspect(input).await },
        )
        .await
    }

    #[tool(
        description = "Run a command in a running sandbox and wait for it. Returns its exit, and the last 64 KiB of stdout and of stderr with how many bytes were cut before them. A command that outlasts its timeout gets SIGTERM, and the result says timed_out."
    )]
    async fn sandbox_exec(
        &self,
        Parameters(input): Parameters<input::Exec>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(
            &extensions,
            move |call| async move { call.exec(input).await },
        )
        .await
    }

    #[tool(
        description = "Stop a sandbox. Its files stay, and checkpoint_restore or the CLI's capsid start can bring it back."
    )]
    async fn sandbox_stop(
        &self,
        Parameters(input): Parameters<input::Sandbox>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(&extensions, move |call| async move {
            call.change(input, Change::Stop).await
        })
        .await
    }

    #[tool(description = "Remove a sandbox, stopping it first if it runs. Its files are gone.")]
    async fn sandbox_remove(
        &self,
        Parameters(input): Parameters<input::Sandbox>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(&extensions, move |call| async move {
            call.change(input, Change::Remove).await
        })
        .await
    }

    #[tool(
        description = "Start copies of a running sandbox, with its processes, memory, and files, and keep it running. Returns the forks' names. Use it to try several approaches from the same state."
    )]
    async fn sandbox_fork(
        &self,
        Parameters(input): Parameters<input::Fork>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(&extensions, move |call| async move {
            call.fork_sandbox(input).await
        })
        .await
    }

    #[tool(
        description = "Describe a file, directory, or symlink in a running sandbox: kind, size, mode, owner, and modification time. A final symlink is described itself unless follow is set."
    )]
    async fn fs_stat(
        &self,
        Parameters(input): Parameters<input::Stat>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(
            &extensions,
            move |call| async move { call.stat(input).await },
        )
        .await
    }

    #[tool(description = "List a directory in a running sandbox, in name order.")]
    async fn fs_list(
        &self,
        Parameters(input): Parameters<input::Path>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(
            &extensions,
            move |call| async move { call.list(input).await },
        )
        .await
    }

    #[tool(
        description = "Read a file in a running sandbox, up to 1 MiB at a time. Returns the content as text when it is UTF-8 and as base64 otherwise, with `end` saying whether the file ends there; read on from offset + bytes when it doesn't."
    )]
    async fn fs_read(
        &self,
        Parameters(input): Parameters<input::Read>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(
            &extensions,
            move |call| async move { call.read(input).await },
        )
        .await
    }

    #[tool(
        description = "Write a file in a running sandbox, making it or replacing what it held; with append, add to its end. The parent directory must exist."
    )]
    async fn fs_write(
        &self,
        Parameters(input): Parameters<input::Write>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(
            &extensions,
            move |call| async move { call.write(input).await },
        )
        .await
    }

    #[tool(
        description = "Set the permission bits of a file or directory in a running sandbox, following a final symlink."
    )]
    async fn fs_chmod(
        &self,
        Parameters(input): Parameters<input::Chmod>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(
            &extensions,
            move |call| async move { call.chmod(input).await },
        )
        .await
    }

    #[tool(
        description = "Make a directory in a running sandbox; with parents, also the missing ones above it."
    )]
    async fn fs_mkdir(
        &self,
        Parameters(input): Parameters<input::Mkdir>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(
            &extensions,
            move |call| async move { call.mkdir(input).await },
        )
        .await
    }

    #[tool(
        description = "Remove a file, a symlink, or an empty directory in a running sandbox; with recursive, a directory and everything in it."
    )]
    async fn fs_remove(
        &self,
        Parameters(input): Parameters<input::Remove>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(
            &extensions,
            move |call| async move { call.remove(input).await },
        )
        .await
    }

    #[tool(
        description = "Rename a file or directory in a running sandbox, replacing a file at the new path."
    )]
    async fn fs_rename(
        &self,
        Parameters(input): Parameters<input::Rename>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(
            &extensions,
            move |call| async move { call.rename(input).await },
        )
        .await
    }

    #[tool(
        description = "Capture a running sandbox's processes, memory, and files as a checkpoint. The sandbox pauses for the capture and keeps running, unless keep_running is false, which stops it. Returns the checkpoint's ID."
    )]
    async fn checkpoint_create(
        &self,
        Parameters(input): Parameters<input::Capture>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(
            &extensions,
            move |call| async move { call.capture(input).await },
        )
        .await
    }

    #[tool(description = "List the project's checkpoints, with the sandbox each was taken of.")]
    async fn checkpoint_list(&self, extensions: Extensions) -> CallToolResult {
        self.answer(&extensions, move |call| async move {
            call.list_checkpoints().await
        })
        .await
    }

    #[tool(
        description = "Take the checkpoint's sandbox back to the checkpoint, stopping it first if it runs: whatever it did since is lost, and it runs again from that point."
    )]
    async fn checkpoint_restore(
        &self,
        Parameters(input): Parameters<input::Restore>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(
            &extensions,
            move |call| async move { call.restore(input).await },
        )
        .await
    }

    #[tool(
        description = "Start new sandboxes from a checkpoint, each with its processes, memory, and files. Returns their names."
    )]
    async fn checkpoint_fork(
        &self,
        Parameters(input): Parameters<input::CheckpointFork>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(&extensions, move |call| async move {
            call.fork_checkpoint(input).await
        })
        .await
    }

    #[tool(description = "Remove a checkpoint. The sandboxes started from it are not affected.")]
    async fn checkpoint_remove(
        &self,
        Parameters(input): Parameters<input::Checkpoint>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(
            &extensions,
            move |call| async move { call.discard(input).await },
        )
        .await
    }

    #[tool(
        description = "Start Chromium on a screen in a sandbox of its own, and wait until it takes code. Returns `screen`, a link or a command with which the person watches it and takes over, such as to sign in, and `secrets`, what browser_fill can type and on which host. Needs a network, which only the person who set up this server can allow."
    )]
    async fn browser_start(
        &self,
        Parameters(input): Parameters<input::Browser>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(&extensions, move |call| async move {
            call.start_browser(input).await
        })
        .await
    }

    #[tool(
        description = "Run Playwright code in a browser. Look first with `return page.locator('body').ariaSnapshot()`, act by role and name, then look again; several steps that need no look fit in one call. Returns the code's `value`, what it logged, `error` if it threw, and the page's URL and title. Tabs, pages, and `state` stay between calls."
    )]
    async fn browser_run(
        &self,
        Parameters(input): Parameters<input::Code>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(&extensions, move |call| async move {
            call.run_code(input).await
        })
        .await
    }

    #[tool(
        description = "Type a secret, such as a password or a one-time code, into a field of the page in front, without seeing it. Works only on pages of the secret's host."
    )]
    async fn browser_fill(
        &self,
        Parameters(input): Parameters<input::Fill>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(
            &extensions,
            move |call| async move { call.fill(input).await },
        )
        .await
    }

    #[tool(
        description = "Ask the person to do something on the browser's screen, such as to sign in, and wait until they click Done there. Tell them where the screen is before you call this. Returns `done`; if it is false, the time was up or they closed the question. Then look at the page to see what they did. It is no proof of an approval."
    )]
    async fn browser_ask(
        &self,
        Parameters(input): Parameters<input::Question>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(
            &extensions,
            move |call| async move { call.ask(input).await },
        )
        .await
    }

    #[tool(
        description = "Take a picture of a sandbox's screen: a browser's, or that of any sandbox with a VNC server on port 5900."
    )]
    async fn screen_shot(
        &self,
        Parameters(input): Parameters<input::Sandbox>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(
            &extensions,
            move |call| async move { call.shoot(input).await },
        )
        .await
    }

    #[tool(
        description = "Click, type, press keys, and scroll on a sandbox's screen, in the order given, and return a picture of it afterwards. Look at the picture before you act again; if the screen was still changing, take another with screen_shot."
    )]
    async fn screen_act(
        &self,
        Parameters(input): Parameters<input::Act>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(
            &extensions,
            move |call| async move { call.act(input).await },
        )
        .await
    }
}

// rmcp's handler macro writes async methods that answer at once.
#[tool_handler]
#[expect(clippy::unused_async_trait_impl)]
impl ServerHandler for Tools {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("capsid", VERSION))
            .with_instructions(INSTRUCTIONS)
    }
}

#[derive(Serialize)]
struct Started {
    name: String,

    id: InstanceId,

    attempt: AttemptId,

    request_id: RequestId,
}

#[derive(Serialize)]
struct Forks {
    names: Vec<Name>,

    request_id: RequestId,
}

#[derive(Serialize)]
struct Read {
    encoding: &'static str,

    content: String,

    bytes: u64,

    end: bool,
}

impl Tools {
    async fn answer<T: Serialize, F: Future<Output = Result<T>>>(
        &self,
        extensions: &Extensions,
        work: impl FnOnce(Call) -> F + Send + 'static,
    ) -> CallToolResult {
        self.answer_with(extensions, |call| async move {
            Ok(vec![text(&work(call).await?)?])
        })
        .await
    }

    // Runs a tool's work on a blocking thread of its own. The CLI's helpers
    // that it shares wait through async closures, whose futures rustc can't
    // prove Send for every lifetime, as the tool router requires; a future
    // that `block_on` drives needn't be Send.
    async fn answer_with<F: Future<Output = Result<Vec<ContentBlock>>>>(
        &self,
        extensions: &Extensions,
        work: impl FnOnce(Call) -> F + Send + 'static,
    ) -> CallToolResult {
        let call = match self.call(extensions) {
            Ok(call) => call,
            Err(error) => return failure(&error),
        };
        let runtime = Handle::current();
        task::spawn_blocking(move || match runtime.block_on(work(call)) {
            Ok(content) => CallToolResult::success(content),
            Err(error) => failure(&error),
        })
        .await
        .unwrap_or_else(|error| failure(&Error::internal("the tool stopped").with_source(error)))
    }

    fn call(&self, extensions: &Extensions) -> Result<Call> {
        let (client, settings) = match &self.served {
            Some(served) => served.clone(),
            None => asked(extensions)?,
        };
        Ok(Call {
            client,
            settings,
            pictures: Arc::clone(&self.pictures),
        })
    }
}

// The client and the settings that a request over HTTP brought.
fn asked(extensions: &Extensions) -> Result<(Client, Settings)> {
    let missing = || Error::internal("an MCP request came without a client to act with");
    let parts = extensions.get::<Parts>().ok_or_else(missing)?;
    let client = parts.extensions.get::<Client>().ok_or_else(missing)?;
    Ok((client.clone(), Settings::from_url(&parts.uri)?))
}

impl Call {
    async fn run_sandbox(&self, input: input::Run) -> Result<Started> {
        let request_id = request_id(input.request_id.as_deref())?;
        let mut line = RunLine::try_parse_from(run_line(input, request_id)).map_err(|error| {
            Error::invalid("the sandbox's settings are invalid").with_source(error)
        })?;
        line.run.egress = self.settings.egress;
        line.run
            .egress_policy
            .clone_from(&self.settings.egress_policy);
        let creation = instance::create::launch(&self.client, line.run, QUIET).await?;
        Ok(Started {
            name: creation.instance.spec.name.to_string(),
            id: creation.instance.id,
            attempt: creation
                .operation
                .attempt
                .unwrap_or(creation.instance.attempt),
            request_id,
        })
    }

    async fn list_sandboxes(&self) -> Result<Vec<Value>> {
        let instances: Vec<Instance> = self.client.list(route::INSTANCES).await?;
        Ok(instances
            .iter()
            .map(|instance| {
                json!({
                    "name": instance.spec.name,
                    "id": instance.id,
                    "state": instance.observed,
                })
            })
            .collect())
    }

    async fn exec(&self, input: input::Exec) -> Result<Finished> {
        let timeout = input
            .timeout_ms
            .map_or(command::DEFAULT_TIMEOUT, Duration::from_millis);
        if timeout.is_zero() || timeout > command::MAX_TIMEOUT {
            return Err(Error::invalid(format!(
                "timeout_ms is from 1 to {}",
                millis(command::MAX_TIMEOUT)
            )));
        }

        let instance: Instance = self
            .client
            .post_empty(&route::instance_wake(&input.sandbox))
            .await?;
        let command = command::Command {
            argv: input.command,
            workdir: input.workdir,
            user: input.user,
            env: input.env,
            stdin: None,
            timeout,
            keep: KEPT_BYTES,
        };
        command::run(&self.client, &instance, command).await
    }

    async fn inspect(&self, input: input::Sandbox) -> Result<Value> {
        Ok(self.client.get(&route::instance(&input.sandbox)).await?)
    }

    async fn change(&self, input: input::Sandbox, change: Change) -> Result<Value> {
        let sandbox: Instance = self.client.get(&route::instance(&input.sandbox)).await?;
        // Capsid removes only a stopped sandbox.
        if matches!(change, Change::Remove) && sandbox.desired != DesiredState::Stopped {
            self.change_to(sandbox.id, Change::Stop, RequestId::new())
                .await?;
        }

        self.change_to(sandbox.id, change, RequestId::new()).await?;
        Ok(json!({ "id": sandbox.id }))
    }

    async fn change_to(
        &self,
        sandbox: InstanceId,
        change: Change,
        request: RequestId,
    ) -> Result<()> {
        instance::change(&self.client, sandbox, change, request, None, QUIET).await?;
        Ok(())
    }

    // Captures the sandbox, which keeps running, forks the capture, and removes it,
    // as `Sandbox.fork` in the Python SDK does. Each step's request ID comes
    // from the call's, so a retry repeats none.
    async fn fork_sandbox(&self, input: input::Fork) -> Result<Forks> {
        let request_id = request_id(input.request_id.as_deref())?;
        let names = fork_names(&input.sandbox, input.count, request_id)?;
        let capture = CreateRequest {
            request_id: step(request_id, 1),
            instance: input.sandbox,
            name: None,
            keep_running: true,
            page_cache: None,
        };
        let record = checkpoint::capture(
            &self.client,
            &capture,
            Until::Forkable,
            checkpoint::CREATE_TIMEOUT,
        )
        .await?;
        let fork = ForkRequest {
            request_id: step(request_id, 2),
            names: names.clone(),
            placement: None,
            network: None,
            queued: false,
        };
        let forked = checkpoint::start_forks(&self.client, record.id, &fork, QUIET).await;
        let removed = checkpoint::discard(
            &self.client,
            record.id,
            step(request_id, 3),
            Some(checkpoint::REMOVE_TIMEOUT),
        )
        .await;
        forked?;
        removed?;
        Ok(Forks { names, request_id })
    }

    fn sandbox_files(&self, sandbox: &str) -> Result<Files<'_>> {
        Ok(Files {
            client: &self.client,
            target: Selector::create(sandbox)?,
            attempt: None,
        })
    }

    async fn files(&self, sandbox: &str, operation: FsOperation) -> Result<FsReply> {
        self.sandbox_files(sandbox)?.call(operation).await
    }

    async fn stat(&self, input: input::Stat) -> Result<Entry> {
        self.sandbox_files(&input.sandbox)?
            .stat(&input.path, input.follow)
            .await
    }

    async fn chmod(&self, input: input::Chmod) -> Result<FsReply> {
        let operation = FsOperation::Set {
            path: input.path,
            mode: Some(parse::mode(&input.mode)?),
            size: None,
            times: None,
        };
        self.files(&input.sandbox, operation).await
    }

    async fn list(&self, input: input::Path) -> Result<Vec<Entry>> {
        self.sandbox_files(&input.sandbox)?.list(&input.path).await
    }

    async fn mkdir(&self, input: input::Mkdir) -> Result<FsReply> {
        let operation = FsOperation::Mkdir {
            path: input.path,
            parents: input.parents,
        };
        self.files(&input.sandbox, operation).await
    }

    async fn remove(&self, input: input::Remove) -> Result<FsReply> {
        let operation = FsOperation::Remove {
            path: input.path,
            recursive: input.recursive,
            missing_ok: input.missing_ok,
        };
        self.files(&input.sandbox, operation).await
    }

    async fn rename(&self, input: input::Rename) -> Result<FsReply> {
        let operation = FsOperation::Rename {
            from: input.from,
            to: input.to,
        };
        self.files(&input.sandbox, operation).await
    }

    async fn read(&self, input: input::Read) -> Result<Read> {
        let length = input.length.unwrap_or(MAX_DATA_BYTES);
        let files = self.sandbox_files(&input.sandbox)?;
        let (data, end) = files.read(&input.path, input.offset, length).await?;
        Ok(read_reply(data, end))
    }

    async fn write(&self, input: input::Write) -> Result<Value> {
        let data = match input.encoding {
            input::Encoding::Text => input.content.into_bytes(),
            input::Encoding::Base64 => STANDARD
                .decode(&input.content)
                .map_err(|error| Error::invalid("content is not base64").with_source(error))?,
        };
        let files = self.sandbox_files(&input.sandbox)?;
        let start = if input.append {
            files.append_offset(&input.path).await?
        } else {
            0
        };
        // An empty write still makes or empties the file.
        let pieces = data
            .chunks(usize::try_from(MAX_DATA_BYTES)?)
            .chain(data.is_empty().then_some(&[][..]));
        let mut offset = start;
        for piece in pieces {
            let truncate = offset == start && !input.append;
            files
                .write_at(&input.path, offset, piece.to_vec(), truncate)
                .await?;
            offset += len_u64(piece.len());
        }
        Ok(json!({ "bytes": data.len() }))
    }

    async fn capture(&self, input: input::Capture) -> Result<Value> {
        let request_id = request_id(input.request_id.as_deref())?;
        let request = CreateRequest {
            request_id,
            instance: input.sandbox,
            name: input.name,
            keep_running: input.keep_running.unwrap_or(true),
            page_cache: None,
        };
        let record = checkpoint::capture(
            &self.client,
            &request,
            Until::Ready,
            checkpoint::CREATE_TIMEOUT,
        )
        .await?;
        let mut summary = summary(&record);
        summary["request_id"] = json!(request_id);
        Ok(summary)
    }

    async fn list_checkpoints(&self) -> Result<Vec<Value>> {
        let records: Vec<Checkpoint> = self.client.list(route::CHECKPOINTS).await?;
        Ok(records.iter().map(summary).collect())
    }

    async fn restore(&self, input: input::Restore) -> Result<Value> {
        let request_id = request_id(input.request_id.as_deref())?;
        let record: Checkpoint = self
            .client
            .get(&route::checkpoint(&input.checkpoint))
            .await?;
        let sandbox: Instance = self.client.get(&route::instance(record.instance)).await?;
        if sandbox.desired != DesiredState::Stopped {
            self.change_to(sandbox.id, Change::Stop, step(request_id, 1))
                .await?;
        }

        let restored = checkpoint::resume(
            &self.client,
            record.id,
            request_id,
            checkpoint::RESTORE_TIMEOUT,
        )
        .await?;
        Ok(json!({
            "id": restored.operation.instance,
            "attempt": restored.operation.attempt,
            "request_id": request_id,
        }))
    }

    async fn discard(&self, input: input::Checkpoint) -> Result<Value> {
        let record = checkpoint::discard(
            &self.client,
            &input.checkpoint,
            RequestId::new(),
            Some(checkpoint::REMOVE_TIMEOUT),
        )
        .await?;
        Ok(summary(&record))
    }

    async fn fork_checkpoint(&self, input: input::CheckpointFork) -> Result<Forks> {
        let request_id = request_id(input.request_id.as_deref())?;
        let record: Checkpoint = self
            .client
            .get(&route::checkpoint(&input.checkpoint))
            .await?;
        let source = record.name.as_deref().unwrap_or("fork");
        let request = ForkRequest {
            request_id,
            names: fork_names(source, input.count, request_id)?,
            placement: None,
            network: None,
            queued: false,
        };
        let creations =
            checkpoint::start_forks(&self.client, &input.checkpoint, &request, QUIET).await?;
        Ok(Forks {
            names: creations
                .into_iter()
                .map(|creation| creation.instance.spec.name)
                .collect(),
            request_id,
        })
    }
}

fn text<T: Serialize>(value: &T) -> Result<ContentBlock> {
    Ok(ContentBlock::text(serde_json::to_string(value)?))
}

// The failure body that `capsid --json` prints, marked as an error.
fn failure(error: &Error) -> CallToolResult {
    let body = FailureBody {
        failure: error.category(),
        reason: error.report().to_string().into(),
    };
    let text = serde_json::to_string(&body).unwrap_or_default();
    CallToolResult::error(vec![ContentBlock::text(text)])
}

fn read_reply(data: Vec<u8>, end: bool) -> Read {
    let bytes = len_u64(data.len());
    match String::from_utf8(data) {
        Ok(content) => Read {
            encoding: "text",
            content,
            bytes,
            end,
        },
        Err(error) => Read {
            encoding: "base64",
            content: STANDARD.encode(error.into_bytes()),
            bytes,
            end,
        },
    }
}

fn request_id(given: Option<&str>) -> Result<RequestId> {
    given.map_or_else(
        || Ok(RequestId::new()),
        |id| {
            id.parse()
                .map_err(|error| Error::invalid("request_id is not a UUID").with_source(error))
        },
    )
}

// The request ID of one step of a call made of several, distinct for each
// step and the same on every retry of the call.
fn step(request: RequestId, step: u128) -> RequestId {
    RequestId::from_uuid(Uuid::from_u128(request.as_uuid().as_u128() ^ step))
}

// Names that a retry repeats: the source's, the request's first eight hex
// digits, and a number.
fn fork_names(source: &str, count: Option<u16>, request: RequestId) -> Result<Vec<Name>> {
    let count = count.unwrap_or(1);
    if count == 0 {
        return Err(Error::invalid("count is at least 1"));
    }

    let simple = request.as_uuid().simple().to_string();
    let prefix = simple.get(..8).unwrap_or(&simple);
    (1..=count)
        .map(|number| Ok(format!("{source}-{prefix}-{number}").parse()?))
        .collect()
}

fn run_line(input: input::Run, request_id: RequestId) -> Vec<String> {
    let mut line = vec!["--detach".to_owned(), format!("--request-id={request_id}")];
    let options = [
        ("--name", input.name),
        ("--entrypoint", input.entrypoint),
        ("--workdir", input.workdir),
        ("--user", input.user),
        ("--cpus", input.cpus.map(|cpus| cpus.to_string())),
        ("--memory-mib", input.memory_mib.map(|mib| mib.to_string())),
        (
            "--memory-reserve-mib",
            input.memory_reserve_mib.map(|mib| mib.to_string()),
        ),
        (
            "--writable-mib",
            input.writable_mib.map(|mib| mib.to_string()),
        ),
    ];
    for (flag, value) in options {
        line.extend(value.map(|value| format!("{flag}={value}")));
    }

    line.extend(input.env.iter().map(|pair| format!("--env={pair}")));
    line.extend([input.image, "--".to_owned()]);
    line.extend(input.command);
    line
}

fn summary(record: &Checkpoint) -> Value {
    json!({
        "id": record.id,
        "name": record.name,
        "sandbox": record.instance,
        "state": record.state.kind().as_str(),
    })
}

#[cfg(test)]
mod tests;
