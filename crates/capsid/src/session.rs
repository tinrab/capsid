use std::{path::Path, process::ExitCode};

use capsid_client::{Client, Credentials};
use capsid_core::Category;
use capsid_error::{Error, Result};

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
    let signed_in = match &selected.endpoint {
        Endpoint::Https { credentials } => {
            Credentials::read(credentials).is_ok_and(|credentials| credentials.sign_in.is_some())
        }
        _ => false,
    };
    // Named on stderr even under --json, so a remote call is never silent.
    if remote {
        eprintln!("using {label}");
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
        (Err(error), Some(leader)) if !leader.is_empty() => Err(Error::failure(
            error.category(),
            format!("the leader is {leader}"),
        )
        .with_source(error)),
        (result, _) => result,
    };
    if remote {
        // A session that ended, or a context signed out, signs in again.
        let label = match &result {
            Err(error) if signed_in && error.category() == Category::Unauthenticated => {
                format!("{label}; run `capsid login`")
            }
            _ => label,
        };
        result.map_err(|error| Error::failure(error.category(), label).with_source(error))
    } else {
        result
    }
}
