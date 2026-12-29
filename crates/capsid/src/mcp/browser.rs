use std::time::Duration;

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    InstanceId, Name, RequestId,
    api::route,
    edge::{Access, Route, Target},
};
use clap::Parser;
use rmcp::{
    handler::server::wrapper::Parameters,
    model::{CallToolResult, ContentBlock, Extensions},
    tool, tool_router,
};
use serde::Serialize;

use crate::{
    browser::{
        driver::{self, Answer},
        start::{self, StartArgs},
    },
    instance::{
        command::{self, Reading},
        create,
    },
    mcp::{Call, QUIET, Tools, handle::Handle, input, request_id, screen, text},
    wait::Progress,
};

// A command line for `capsid browser start`, as `RunLine` is for `capsid run`.
#[derive(Parser)]
#[command(no_binary_name = true)]
struct StartLine {
    #[command(flatten)]
    start: StartArgs,
}

#[derive(Serialize)]
pub(crate) struct Started {
    name: Name,

    // A link for a person's browser, or a command for their terminal.
    screen: String,

    secrets: Vec<Offered>,
}

// A secret that `browser_fill` can type.
#[derive(Serialize)]
struct Offered {
    name: String,

    host: String,
}

#[tool_router(router = browser_tools, vis = "pub(crate)")]
impl Tools {
    #[tool(
        title = "Start a browser",
        description = "Start Chromium on a screen in a sandbox of its own. Once it takes code, returns `screen`, a link or a command with which the person watches it and takes over, such as to sign in, and `secrets`, what browser_fill can type and on which host. Needs a network, which only the person who set up this server can allow.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = true
        )
    )]
    async fn browser_start(
        &self,
        Parameters(input): Parameters<input::Browser>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(&extensions, input, Call::start_browser)
            .await
    }

    #[tool(
        title = "Run code in a browser",
        description = "Run Playwright code in a browser. Look first with `return page.locator('body').ariaSnapshot()`, act by role and name, then look again; several steps that need no look fit in one call. A dialog of the page is dismissed and logged, unless the code answers it with `page.once('dialog', (dialog) => dialog.accept())`. Returns the code's `value`, what it logged, `error` if it threw, and the page's URL and title, all in at most 48 KiB. Tabs, pages, and `state` stay between calls. To cancel code ends its process, which empties `state`.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = true
        )
    )]
    async fn browser_run(
        &self,
        Parameters(input): Parameters<input::Code>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(&extensions, input, Call::run_code).await
    }

    #[tool(
        title = "Type a secret",
        description = "Type a secret, such as a password or a one-time code, into a field of the page in front, without seeing it. Works only on pages of the secret's host.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = true
        )
    )]
    async fn browser_fill(
        &self,
        Parameters(input): Parameters<input::Fill>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(&extensions, input, Call::fill).await
    }

    #[tool(
        title = "Ask the person",
        description = "Ask the person to do something on the browser's screen, such as to sign in, until they click Done there. Tell them where the screen is before you call this. Returns `done`; if it is false, the time was up or they closed the question. Then look at the page to see what they did. It is no proof of an approval.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn browser_ask(
        &self,
        Parameters(input): Parameters<input::Question>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(&extensions, input, Call::ask).await
    }
}

impl Call {
    async fn start_browser(self, input: input::Browser) -> Result<Vec<ContentBlock>> {
        if !self.settings.has_network() {
            return Err(Error::denied(
                "a browser needs a network, and this server gives sandboxes none; the person who \
                 set it up can allow it with `capsid mcp --egress public`, or with \
                 `?egress=public` at the end of the server's URL",
            ));
        }

        let deadline = self.starts_until(input.wait_ms)?;
        let request_id = request_id(input.request_id.as_deref())?;
        let mut line =
            StartLine::try_parse_from(start_line(input, request_id)).map_err(|error| {
                Error::invalid("the browser's settings are invalid").with_source(error)
            })?;
        line.start.egress = self.settings.egress;
        line.start
            .egress_policy
            .clone_from(&self.settings.egress_policy);
        line.start.secrets.clone_from(&self.settings.secrets);
        line.start.record = self.settings.record;
        let request = start::prepare(&self.client, line.start, QUIET).await?;
        self.submit(&request).await?;
        self.settle(Handle::Browser(request_id), deadline).await
    }

    pub(crate) async fn started_browser(&self, request: RequestId) -> Result<Progress<Started>> {
        let browser = match self.launched(request).await? {
            Progress::Done(browser) => browser,
            Progress::Pending(status) => return Ok(Progress::Pending(status)),
        };
        if !browser.asleep() && !create::ready(&browser)? {
            return Ok(Progress::Pending("waiting for the browser to open".into()));
        }

        let name = browser.spec.name;
        let secrets = self.settings.secrets.iter().map(|(name, secret)| Offered {
            name: name.clone(),
            host: secret.host.clone(),
        });
        Ok(Progress::Done(Started {
            screen: match (screens(&self.client).await, self.client.project()) {
                (Some(url), _) => format!("{url}/{name}"),
                (None, Some(project)) => format!("capsid --project {project} screen {name}"),
                (None, None) => format!("capsid screen {name}"),
            },
            name,
            secrets: secrets.collect(),
        }))
    }

    async fn run_code(self, input: input::Code) -> Result<Vec<ContentBlock>> {
        let deadline = self.starts_until(input.wait_ms)?;
        let request = request_id(input.request_id.as_deref())?;
        let timeout = input
            .timeout_ms
            .map_or(driver::DEFAULT_TIMEOUT, Duration::from_millis);
        let browser = self.wake(&input.sandbox).await?;
        driver::start(&self.client, &browser, request, input.code, timeout).await?;
        let handle = Handle::Code {
            browser: browser.id,
            request,
            picture: input.screenshot,
        };
        self.settle(handle, deadline).await
    }

    // The answer of code that ended, with a picture of the screen if `picture`.
    pub(crate) async fn ran_code(
        &self,
        browser: InstanceId,
        reading: &Reading,
        picture: bool,
    ) -> Result<Vec<ContentBlock>> {
        let mut content = vec![text(&Answer::of(reading)?)?];
        if picture {
            let shot = screen::shoot(&self.client, browser, &self.pictures).await?;
            content.push(shot.block());
        }
        Ok(content)
    }

    async fn fill(self, input: input::Fill) -> Result<Answer> {
        let browser = self.wake(&input.sandbox).await?;
        driver::fill(&self.client, &browser, &input.secret, &input.selector).await
    }

    async fn ask(self, input: input::Question) -> Result<Vec<ContentBlock>> {
        let deadline = self.starts_until(input.wait_ms)?;
        let request = request_id(input.request_id.as_deref())?;
        let timeout = input
            .timeout_ms
            .map_or(driver::ASK_TIMEOUT, Duration::from_millis);
        let question = driver::question_command(input.message, timeout)?;
        let browser = self.wake(&input.sandbox).await?;
        command::start(&self.client, &browser, request, question).await?;
        let handle = Handle::Question {
            browser: browser.id,
            request,
        };
        self.settle(handle, deadline).await
    }
}

fn start_line(input: input::Browser, request_id: RequestId) -> Vec<String> {
    let mut line = vec![format!("--request-id={request_id}")];
    line.extend(input.profile.map(|profile| format!("--profile={profile}")));
    line.extend(["--".to_owned(), input.name]);
    line.extend(input.url);
    line
}

// Where people see the screens of the project's sandboxes. The browser runs
// already, so an answer that doesn't come, or that the caller's roles don't
// allow, leaves the command.
async fn screens(client: &Client) -> Option<String> {
    let routes: Vec<Route> = client.list(route::ROUTES).await.ok()?;
    routes
        .into_iter()
        .find(|route| route.spec.target == Target::Screens && route.spec.access == Access::People)
        .and_then(|route| route.url)
}
