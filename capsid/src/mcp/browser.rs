use std::time::Duration;

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    Name, RequestId, Selector,
    api::route,
    edge::{Access, Route, Target},
};
use clap::Parser;
use rmcp::model::ContentBlock;
use serde::Serialize;

use crate::{
    browser::{self, ASK_TIMEOUT, Answer, start::StartArgs},
    instance::{command::DEFAULT_TIMEOUT, forward},
    mcp::{Call, QUIET, input, request_id, screen, text},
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

    request_id: RequestId,
}

// A secret that `browser_fill` can type.
#[derive(Serialize)]
struct Offered {
    name: String,

    host: String,
}

#[derive(Serialize)]
pub(crate) struct Asked {
    // Whether someone clicked Done in time.
    done: bool,
}

impl Call {
    pub(crate) async fn start_browser(&self, input: input::Browser) -> Result<Started> {
        if !self.settings.has_network() {
            return Err(Error::denied(
                "a browser needs a network, and this server gives sandboxes none; the person who \
                 set it up can allow it with `capsid mcp --egress public`, or with \
                 `?egress=public` at the end of the server's URL",
            ));
        }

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
        let browser = browser::start::start(&self.client, line.start, QUIET).await?;
        let name = browser.spec.name;
        let secrets = self.settings.secrets.iter().map(|(name, secret)| Offered {
            name: name.clone(),
            host: secret.host.clone(),
        });
        Ok(Started {
            screen: match (screens(&self.client).await, self.client.project()) {
                (Some(url), _) => format!("{url}/{name}"),
                (None, Some(project)) => format!("capsid --project {project} screen {name}"),
                (None, None) => format!("capsid screen {name}"),
            },
            name,
            secrets: secrets.collect(),
            request_id,
        })
    }

    pub(crate) async fn run_code(&self, input: input::Code) -> Result<Vec<ContentBlock>> {
        let browser = Selector::create(&input.sandbox)?;
        let timeout = input
            .timeout_ms
            .map_or(DEFAULT_TIMEOUT, Duration::from_millis);
        let (browser, answer) =
            browser::run_code(&self.client, &browser, input.code, timeout).await?;
        let mut content = vec![text(&answer)?];
        if input.screenshot {
            let shot = screen::shoot(&self.client, browser.id, &self.pictures).await?;
            content.push(shot.block());
        }
        Ok(content)
    }

    pub(crate) async fn fill(&self, input: input::Fill) -> Result<Answer> {
        let browser = Selector::create(&input.sandbox)?;
        browser::fill(&self.client, &browser, &input.secret, &input.selector).await
    }

    pub(crate) async fn ask(&self, input: input::Question) -> Result<Asked> {
        let browser = Selector::create(&input.sandbox)?;
        let timeout = input.timeout_ms.map_or(ASK_TIMEOUT, Duration::from_millis);
        let done = browser::ask(&self.client, &browser, input.message, timeout).await?;
        Ok(Asked { done })
    }

    pub(crate) async fn shoot(&self, input: input::Sandbox) -> Result<Vec<ContentBlock>> {
        let sandbox = forward::wake(&self.client, &Selector::create(&input.sandbox)?).await?;
        let shot = screen::shoot(&self.client, sandbox.id, &self.pictures).await?;
        Ok(vec![text(&shot)?, shot.block()])
    }

    pub(crate) async fn act(&self, input: input::Act) -> Result<Vec<ContentBlock>> {
        let sandbox = forward::wake(&self.client, &Selector::create(&input.sandbox)?).await?;
        let shot = screen::act(&self.client, sandbox.id, &input.actions, &self.pictures).await?;
        Ok(vec![text(&shot)?, shot.block()])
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
