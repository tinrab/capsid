use std::{path::Path, process::ExitCode};

use capsid::error::{Error, Result};
use capsid_client::Client;
use capsid_protocol::ErrorReport;

use crate::context::{self, Endpoint};

// Where a command connects and the project it acts in.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Target<'a> {
    pub(crate) context: Option<&'a str>,

    pub(crate) socket: Option<&'a Path>,

    pub(crate) project: Option<&'a str>,
}

pub(crate) async fn run(
    target: Target<'_>,
    command: impl AsyncFnOnce(&Client) -> Result<ExitCode>,
) -> Result<ExitCode> {
    let selected = context::select(target.context, target.socket)?;
    let label = selected.label();
    let remote = matches!(
        selected.endpoint,
        Endpoint::Ssh { .. } | Endpoint::Https { .. }
    );
    if remote {
        eprintln!("Using {label}");
    }

    let client = selected
        .endpoint
        .client()?
        .in_project(target.project.map(str::to_owned).or(selected.project));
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
