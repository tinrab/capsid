use std::time::Duration;

use capsid_client::Client;
use capsid_core::{
    millis,
    units::{KIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_model::{Instance, Selector};
use capsid_protocol::ExitOutcome;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::instance::{
    command::{self, MAX_TIMEOUT},
    forward,
};

const CLIENT: &str = "/opt/browser/client.mjs";

// The driver's answers have at most half of this.
const KEPT_BYTES: usize = bytes_usize(512 * KIB);

const FILL_TIMEOUT: Duration = Duration::from_secs(10);

// How long the client may take beside the code: it waits for a driver that is
// starting, and stops one that is stuck.
const CLIENT_GRACE: Duration = Duration::from_secs(45);

// What the code left behind, or why it failed.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Answer {
    pub(crate) value: Value,

    pub(crate) log: Vec<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) error: Option<String>,

    // The tab in front.
    pub(crate) url: String,

    pub(crate) title: String,
}

pub(crate) async fn run(
    client: &Client,
    target: &Selector,
    code: String,
    timeout: Duration,
) -> Result<(Instance, Answer)> {
    check_timeout(timeout, "the code may take")?;
    let browser = forward::wake(client, target).await?;
    let argv = ["run".to_owned(), millis(timeout).to_string()];
    let answer = call(client, &browser, argv, Some(code.into_bytes()), timeout).await?;
    Ok((browser, answer))
}

// Shows a question on the browser's screen, and answers whether someone clicked
// Done before the time was up.
pub(crate) async fn ask(
    client: &Client,
    target: &Selector,
    question: String,
    timeout: Duration,
) -> Result<bool> {
    check_timeout(timeout, "a question can wait")?;
    let browser = forward::wake(client, target).await?;
    let argv = ["ask".to_owned(), millis(timeout).to_string()];
    let answer = call(client, &browser, argv, Some(question.into_bytes()), timeout).await?;
    match answer.error {
        Some(error) => Err(Error::invalid(error)),
        None => Ok(answer.value == Value::Bool(true)),
    }
}

fn check_timeout(timeout: Duration, what: &str) -> Result<()> {
    if timeout.is_zero() || timeout > MAX_TIMEOUT {
        return Err(Error::invalid(format!(
            "{what} at most {} seconds",
            MAX_TIMEOUT.as_secs()
        )));
    }
    Ok(())
}

pub(crate) async fn fill(
    client: &Client,
    target: &Selector,
    secret: &str,
    selector: &str,
) -> Result<Answer> {
    let browser = forward::wake(client, target).await?;
    let argv = ["fill", secret, selector].map(str::to_owned);
    let answer = call(client, &browser, argv, None, FILL_TIMEOUT).await?;
    match answer.error {
        Some(error) => Err(Error::conflict(error)),
        None => Ok(answer),
    }
}

async fn call(
    client: &Client,
    browser: &Instance,
    arguments: impl IntoIterator<Item = String>,
    stdin: Option<Vec<u8>>,
    timeout: Duration,
) -> Result<Answer> {
    let mut argv = vec!["node".to_owned(), CLIENT.to_owned()];
    argv.extend(arguments);
    let command = command::Command {
        argv,
        workdir: None,
        user: None,
        env: Vec::new(),
        stdin,
        timeout: timeout + CLIENT_GRACE,
        keep: KEPT_BYTES,
    };
    let finished = command::run(client, browser, command).await?;
    match finished.exit {
        ExitOutcome::Code(0) => Ok(serde_json::from_str(&finished.stdout)?),
        _ if finished.timed_out => Err(Error::timed_out("the browser's driver did not answer")),
        _ => Err(Error::invalid(format!(
            "{} has no browser that `capsid browser` can drive: {}",
            browser.spec.name,
            finished.stderr.trim()
        ))),
    }
}
