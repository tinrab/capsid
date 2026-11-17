use std::{path::Path, process::ExitCode};

use cell::{
    client::Client,
    error::{Error, Result},
};
use cell_protocol::ErrorReport;

use crate::context::{self, Endpoint};

pub(crate) async fn run(
    context: Option<&str>,
    socket: Option<&Path>,
    command: impl AsyncFnOnce(&Client) -> Result<ExitCode>,
) -> Result<ExitCode> {
    let selected = context::select(context, socket)?;
    let label = selected.label();
    let remote = matches!(selected.endpoint, Endpoint::Ssh { .. });
    if remote {
        eprintln!("Using {label}");
    }

    let client = selected.endpoint.client()?;
    let leader = client.leader_notice();
    let result = command(&client).await;
    // A follower answers reads from state that may lag, and refuses changes.
    let result = match (result, leader.get()) {
        (Ok(code), Some(leader)) => {
            eprintln!(
                "warning: this controller follows {}; its answer may be stale",
                if leader.is_empty() {
                    "an unknown leader"
                } else {
                    &leader
                }
            );
            Ok(code)
        }
        (Err(error), Some(leader)) if !leader.is_empty() => Err(Error::new(
            error.category(),
            format!("{}; the leader is {leader}", error.report()),
        )),
        (result, _) => result,
    };
    if remote {
        result.map_err(|error| error.context(label))
    } else {
        result
    }
}
