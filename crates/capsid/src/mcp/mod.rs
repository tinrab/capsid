mod blender;
mod browser;
mod checkpoint;
mod files;
mod handle;
mod image;
mod input;
pub(crate) mod remote;
mod sandbox;
mod screen;
mod settings;
pub(crate) mod shell;
mod wait;

use std::{process::ExitCode, result, sync::Arc, time::Duration};

use capsid_client::Client;
use capsid_core::ErrorReport as _;
use capsid_error::{Error, Result};
use capsid_model::{
    Instance, RequestId, Selector,
    api::{FailureBody, route},
    release::RELEASE,
};
use http::request::Parts;
use rmcp::{
    RoleServer, ServerHandler, ServiceExt as _,
    handler::server::router::tool::ToolRouter,
    model::{
        CallToolResult, ContentBlock, ErrorData, Extensions, Implementation,
        InitializeRequestParams, InitializeResult, ServerCapabilities, ServerConfig,
    },
    service::RequestContext,
    tool_handler,
    transport::stdio,
};
use serde::Serialize;
use tokio::{
    runtime::Handle,
    sync::Semaphore,
    task,
    time::{Instant, timeout},
};

use crate::{output::Output, session};

pub(crate) use self::settings::Settings;

const INSTRUCTIONS: &str = "\
Capsid runs each sandbox in its own microVM. Start one with sandbox_run, then work in it with \
sandbox_exec and the fs_* tools, which read and change one file at a time; fs_download and \
fs_upload return a command for your own shell instead, for files that are too big or no text. \
An idle sandbox sleeps, and the next call wakes it as it was. A call waits up to 30 seconds \
for what it starts. Longer work goes on by itself, and the answer has \"running\": true and a \
handle: pass it to wait until the result is there, or to cancel. A failed call returns \
{\"failure\": CATEGORY, \"reason\": ...}; not_found, conflict, and invalid_input are worth \
reading before a retry. To try something risky, checkpoint_create first and \
checkpoint_restore after, or sandbox_fork to get copies to try things in parallel. \
image_commit keeps what you installed in a sandbox as an image to start others from, and \
image_build makes one from a Dockerfile. Remove what you started with sandbox_remove and checkpoint_remove when you are done.

For the web, browser_start starts a browser in a sandbox of its own. Work in a loop: look, \
act, and look again. browser_run with `return page.locator('body').ariaSnapshot()` says what \
is on the page and what each thing is called, in less than its HTML or a picture; then act \
on it by role and name, as in `await page.getByRole('button', {name: 'Search'}).click()`. \
Use screen_shot and screen_act for what Playwright can't reach, such as a canvas, and for \
any other sandbox with a screen. \
Before a step you can't take back, checkpoint_create or sandbox_fork the browser: a copy has \
its tabs and sign-ins too. Where a page asks for a sign-in, a code, or a CAPTCHA, ask the \
person to do it on the screen: first tell them where it is, which browser_start returned as \
`screen`, then call browser_ask, which shows them what to do until they click Done. \
Never ask for a password in the conversation.

For 3D models, renders, and .blend files, blender_start starts Blender, and blender_exec runs \
Python code in it. Build in small steps: write code, look at the pictures it returns, and fix \
what is wrong. Objects that float, intersect, or have the wrong size show best from two sides. \
Export under /work, as in `bpy.ops.export_scene.gltf(filepath='/work/chair.glb')`. For final \
light and materials, render to a PNG file and open it with fs_read. To build many models or \
frames with a script that works, `capsid blender run` in the person's shell does them side by \
side on many machines.";

// Claude Code cuts longer ones.
const _: () = assert!(INSTRUCTIONS.len() <= 4096);

// Leaves most of a call's time for its work.
const WAKE_TIMEOUT: Duration = Duration::from_secs(25);

// Pictures taken at once, each up to 25 MB until it is encoded; others wait.
const MAX_PICTURES: usize = 8;

// Progress of the CLI's helpers goes to stderr unless it's quiet; stdout
// carries the protocol.
const QUIET: Output = Output { json: true };

// The tools over standard input and output act through the client of the
// CLI that serves them; over HTTP each request brings the client of the
// person who sent it, and its settings in the URL.
#[derive(Clone)]
pub(crate) struct Tools {
    served: Option<Served>,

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

#[derive(Clone)]
struct Served {
    client: Client,

    settings: Settings,

    // How the agent's own shell runs the CLI, when it is on this machine.
    cli: Option<String>,
}

// One tool call, through the client it acts with.
struct Call {
    client: Client,

    settings: Settings,

    cli: Option<String>,

    pictures: Arc<Semaphore>,

    started: Instant,
}

pub(crate) async fn run(
    client: &Client,
    target: session::Target<'_>,
    settings: Settings,
) -> Result<ExitCode> {
    let tools = Tools {
        served: Some(Served {
            client: client.clone(),
            settings,
            cli: Some(shell::command_line(target)),
        }),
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

// rmcp's handler macro writes async methods that answer at once.
#[tool_handler]
#[expect(clippy::unused_async_trait_impl)]
impl ServerHandler for Tools {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("capsid", RELEASE))
            .with_instructions(INSTRUCTIONS)
    }

    async fn initialize(
        &self,
        request: InitializeRequestParams,
        context: RequestContext<RoleServer>,
    ) -> result::Result<InitializeResult, ErrorData> {
        let mut answer = self.negotiate_initialize(&request)?;
        context.peer.set_peer_info(request);
        // What is wrong with the settings, each call says.
        if let Ok(served) = self.served(&context.extensions) {
            answer.instructions = Some(instructions(&served.settings));
        }
        Ok(answer)
    }
}

impl Tools {
    fn tool_router() -> ToolRouter<Self> {
        Self::sandbox_tools()
            + Self::file_tools()
            + Self::checkpoint_tools()
            + Self::image_tools()
            + Self::browser_tools()
            + Self::blender_tools()
            + Self::screen_tools()
            + Self::wait_tools()
    }

    async fn answer<I: Send + 'static, T: Serialize, F: Future<Output = Result<T>>>(
        &self,
        extensions: &Extensions,
        input: I,
        work: impl FnOnce(Call, I) -> F + Send + 'static,
    ) -> CallToolResult {
        self.answer_with(extensions, input, |call, input| async move {
            Ok(vec![text(&work(call, input).await?)?])
        })
        .await
    }

    // Runs a tool's work on a blocking thread of its own. The CLI's helpers
    // that it shares wait through async closures, whose futures rustc can't
    // prove Send for every lifetime, as the tool router requires; a future
    // that `block_on` drives needn't be Send.
    async fn answer_with<I: Send + 'static, F: Future<Output = Result<Vec<ContentBlock>>>>(
        &self,
        extensions: &Extensions,
        input: I,
        work: impl FnOnce(Call, I) -> F + Send + 'static,
    ) -> CallToolResult {
        let call = match self.call(extensions) {
            Ok(call) => call,
            Err(error) => return failure(&error),
        };
        let runtime = Handle::current();
        task::spawn_blocking(move || match runtime.block_on(work(call, input)) {
            Ok(content) => CallToolResult::success(content),
            Err(error) => failure(&error),
        })
        .await
        .unwrap_or_else(|error| failure(&Error::internal("the tool stopped").with_source(error)))
    }

    fn served(&self, extensions: &Extensions) -> Result<Served> {
        match &self.served {
            Some(served) => Ok(served.clone()),
            None => asked(extensions),
        }
    }

    fn call(&self, extensions: &Extensions) -> Result<Call> {
        let Served {
            client,
            settings,
            cli,
        } = self.served(extensions)?;
        Ok(Call {
            client,
            settings,
            cli,
            pictures: Arc::clone(&self.pictures),
            started: Instant::now(),
        })
    }
}

// The hosts with a login come first, since a client may cut what is long.
fn instructions(settings: &Settings) -> String {
    let reach = settings.egress.reach();
    let hosts = settings.egress.secret_hosts();
    if hosts.is_empty() {
        return format!("{reach}.\n\n{INSTRUCTIONS}");
    }

    let hosts = hosts.into_iter().collect::<Vec<_>>().join(", ");
    format!(
        "Requests from a sandbox to {hosts} already get a login, which Capsid adds outside the \
         sandbox. Leave the credentials there as they are, and ask for none. {reach}.\n\n\
         {INSTRUCTIONS}"
    )
}

// The client and the settings that a request over HTTP brought.
fn asked(extensions: &Extensions) -> Result<Served> {
    let missing = || Error::internal("an MCP request came without a client to act with");
    let parts = extensions.get::<Parts>().ok_or_else(missing)?;
    let client = parts.extensions.get::<Client>().ok_or_else(missing)?;
    Ok(Served {
        client: client.clone(),
        settings: Settings::from_url(&parts.uri)?,
        cli: None,
    })
}

impl Call {
    // The sandbox once it is awake. The wake goes on by itself, so a call that
    // comes too early can be repeated.
    async fn wake(&self, sandbox: &str) -> Result<Instance> {
        let route = route::instance_wake(&Selector::create(sandbox)?);
        match timeout(WAKE_TIMEOUT, self.client.post_empty(&route)).await {
            Ok(sandbox) => Ok(sandbox?),
            Err(elapsed) => Err(Error::busy(
                "the sandbox is still waking, and nothing was done; make the same call again",
            )
            .with_source(elapsed)),
        }
    }

    // Refuses what can't work in a sandbox without a network.
    fn require_network(&self, what: &str) -> Result<()> {
        if self.settings.egress.has_network() {
            return Ok(());
        }
        Err(Error::denied(format!(
            "{what} needs a network, and this server gives sandboxes none; the person who set it \
             up can allow it with `capsid mcp --egress public` or `--allow-host HOST`, or with \
             `?egress=public` or `?allow-host=HOST` at the end of the server's URL"
        )))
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

fn request_id(given: Option<&str>) -> Result<RequestId> {
    given.map_or_else(
        || Ok(RequestId::new()),
        |id| {
            id.parse()
                .map_err(|error| Error::invalid("request_id is not a UUID").with_source(error))
        },
    )
}

#[cfg(test)]
mod tests;
