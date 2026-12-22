use std::{process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{Instance, Launch};
use tokio::time;

use crate::instance::exec;

const SHELL: &str = "/bin/sh";

// The shell is PID 1 of a container, which ignores a signal that has no
// handler, so a stop would last its whole grace without the trap.
const IDLE: &str = "trap 'exit 0' TERM INT; while :; do sleep 3600 & wait $!; done";

// The command that runs `text` as a person would type it.
pub(crate) fn command(text: impl Into<String>) -> Vec<String> {
    vec![SHELL.to_owned(), "-c".to_owned(), text.into()]
}

// The command that runs `text` up to its first failing line.
pub(crate) fn script(text: impl Into<String>) -> Vec<String> {
    vec![SHELL.to_owned(), "-ec".to_owned(), text.into()]
}

// Makes the application of a sandbox that commands drive wait between them.
pub(crate) fn idle(launch: &mut Launch) {
    launch.entrypoint = Some(SHELL.to_owned());
    launch.argv = vec!["-c".to_owned(), IDLE.to_owned()];
}

// Runs the script `text` in the sandbox with its output streamed here. `what`
// names it in errors.
pub(crate) async fn run_script(
    client: &Client,
    sandbox: &Instance,
    what: &str,
    text: String,
    timeout: Duration,
) -> Result<()> {
    // no-slop-allow: no-discarded-error -- an elapsed timeout carries nothing but its timeout
    let code = time::timeout(timeout, exec::streamed(client, sandbox, script(text)))
        .await
        .map_err(|_| {
            Error::timed_out(format!("{what} ran longer than {}s", timeout.as_secs()))
        })??;
    if code != ExitCode::SUCCESS {
        return Err(Error::invalid(format!(
            "{what} failed; its output is above"
        )));
    }
    Ok(())
}
