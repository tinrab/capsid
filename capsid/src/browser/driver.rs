use std::time::Duration;

use capsid_client::Client;
use capsid_core::{
    millis,
    units::{KIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_model::{Instance, RequestId};
use capsid_protocol::ExitOutcome;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::instance::{
    command::{self, Command, MAX_TIMEOUT, Reading},
    files::Files,
};

const CLIENT: &str = "/opt/browser/client.mjs";

// The driver's answers have at most half of this.
const KEPT_BYTES: usize = bytes_usize(512 * KIB);

const FILL_TIMEOUT: Duration = Duration::from_secs(20);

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

impl Answer {
    // What the client printed.
    pub(crate) fn of(reading: &Reading) -> Result<Self> {
        match reading.exit {
            Some(ExitOutcome::Code(0)) => Ok(serde_json::from_str(&reading.stdout)?),
            _ if reading.timed_out => Err(Error::timed_out("the browser's driver did not answer")),
            Some(ExitOutcome::Signal(_)) => Err(Error::conflict("a signal ended the command")),
            _ => Err(Error::invalid(format!(
                "the sandbox has no browser that `capsid browser` can drive: {}",
                reading.stderr.trim()
            ))),
        }
    }

    // Whether someone clicked Done under a question.
    pub(crate) fn done(self) -> Result<bool> {
        match self.error {
            Some(error) => Err(Error::invalid(error)),
            None => Ok(self.value == Value::Bool(true)),
        }
    }
}

pub(crate) async fn run(
    client: &Client,
    browser: &Instance,
    code: String,
    timeout: Duration,
) -> Result<Answer> {
    let command = code_command(timeout, None)?;
    call(client, browser, command, Some(code.into_bytes())).await
}

// Has the browser run code, whose answer the command of the same request writes.
pub(crate) async fn start(
    client: &Client,
    browser: &Instance,
    request: RequestId,
    code: String,
    timeout: Duration,
) -> Result<()> {
    // A repeated request leaves the code of the first one alone.
    if command::exists(client, browser.id, request).await? {
        return Ok(());
    }

    let file = format!("/tmp/capsid-{request}.js");
    let command = code_command(timeout, Some(file.clone()))?;
    Files::of(client, browser)?
        .write_at(&file, 0, code.into_bytes(), true)
        .await?;
    command::start(client, browser, request, command).await
}

// The client removes the file once it has the code.
fn code_command(timeout: Duration, file: Option<String>) -> Result<Command> {
    check_timeout(timeout, "the code may take")?;
    let arguments = ["run".to_owned(), millis(timeout).to_string()];
    Ok(client_command(
        arguments.into_iter().chain(file),
        timeout + CLIENT_GRACE,
    ))
}

// Shows a question on the browser's screen, and answers whether someone clicked
// Done before the time was up.
pub(crate) async fn ask(
    client: &Client,
    browser: &Instance,
    question: String,
    timeout: Duration,
) -> Result<bool> {
    let command = question_command(question, timeout)?;
    call(client, browser, command, None).await?.done()
}

pub(crate) fn question_command(question: String, timeout: Duration) -> Result<Command> {
    check_timeout(timeout, "a question can wait")?;
    let arguments = ["ask".to_owned(), millis(timeout).to_string(), question];
    Ok(client_command(arguments, timeout + CLIENT_GRACE))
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
    browser: &Instance,
    secret: &str,
    selector: &str,
) -> Result<Answer> {
    let arguments = ["fill", secret, selector].map(str::to_owned);
    let command = client_command(arguments, FILL_TIMEOUT);
    let answer = call(client, browser, command, None).await?;
    match answer.error {
        Some(error) => Err(Error::conflict(error)),
        None => Ok(answer),
    }
}

fn client_command(arguments: impl IntoIterator<Item = String>, timeout: Duration) -> Command {
    let mut argv = vec!["node".to_owned(), CLIENT.to_owned()];
    argv.extend(arguments);
    Command {
        argv,
        timeout: Some(timeout),
        ..Command::default()
    }
}

async fn call(
    client: &Client,
    browser: &Instance,
    command: Command,
    stdin: Option<Vec<u8>>,
) -> Result<Answer> {
    Answer::of(&command::run(client, browser, command, stdin, KEPT_BYTES).await?)
}
