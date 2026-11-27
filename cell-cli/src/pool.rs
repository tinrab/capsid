use std::{io::Write, path::PathBuf, process::ExitCode};

use cell::{
    api::ClaimRelease,
    client::{Client, route},
    error::{Error, Result},
    pool::{
        Change, ChangeRequest, Claim, ClaimRequest, ClaimState, CreateRequest, Inspection, Pool,
        Spec,
    },
};
use cell_model::{AttemptId, RequestId};
use clap::Subcommand;

use crate::{
    cli::{RequestArgs, TargetArgs},
    output,
};

const MILLIS_PER_SECOND: u64 = 1000;

#[derive(Subcommand)]
pub(crate) enum Command {
    Create {
        file: PathBuf,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls,

    Inspect(TargetArgs),

    Pause {
        target: String,

        #[command(flatten)]
        request: RequestArgs,
    },

    Resume {
        target: String,

        #[command(flatten)]
        request: RequestArgs,
    },

    Resize {
        target: String,

        #[arg(long)]
        ready: u16,

        #[arg(long)]
        max_total: u16,

        #[command(flatten)]
        request: RequestArgs,
    },

    Rm {
        target: String,

        #[arg(long)]
        force: bool,

        #[command(flatten)]
        request: RequestArgs,
    },

    Claim {
        target: String,

        #[command(flatten)]
        request: RequestArgs,

        #[arg(long)]
        lease_seconds: Option<u64>,

        #[arg(long, default_value_t = 0)]
        wait_seconds: u64,
    },

    Lease {
        lease: RequestId,
    },

    Release {
        lease: RequestId,

        #[arg(long)]
        expected_attempt: Option<AttemptId>,
    },

    Cancel {
        lease: RequestId,
    },
}

pub(crate) async fn run(client: &Client, command: Command, json: bool) -> Result<ExitCode> {
    match command {
        Command::Create { file, request } => create(client, file, request, json).await?,
        Command::Ls => {
            let result: Vec<Pool> = client.get(route::POOLS).await?;
            output::print_json(&result)?;
        }
        Command::Inspect(args) => {
            let result: Inspection = client
                .get(&route::select(route::POOLS, &args.target)?)
                .await?;
            output::print_json(&result)?;
        }
        Command::Pause { target, request } => {
            change(client, &target, request, Change::Pause, json).await?;
        }
        Command::Resume { target, request } => {
            change(client, &target, request, Change::Resume, json).await?;
        }
        Command::Resize {
            target,
            ready,
            max_total,
            request,
        } => {
            let capacity = Change::Capacity { ready, max_total };
            change(client, &target, request, capacity, json).await?;
        }
        Command::Rm {
            target,
            force,
            request,
        } => change(client, &target, request, Change::Remove { force }, json).await?,
        Command::Claim {
            target,
            request,
            lease_seconds,
            wait_seconds,
        } => claim(client, &target, request, lease_seconds, wait_seconds, json).await?,
        Command::Lease { lease } => {
            let result: Claim = client.get(&route::item(route::POOL_CLAIMS, lease)).await?;
            output::print_json(&result)?;
        }
        Command::Release {
            lease,
            expected_attempt,
        } => release(client, lease, expected_attempt).await?,
        Command::Cancel { lease } => {
            let path = format!("{}/cancel", route::item(route::POOL_CLAIMS, lease));
            let result: Claim = client.post(&path, &()).await?;
            output::print_json(&result)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn release(client: &Client, lease: RequestId, expected_attempt: Option<AttemptId>) -> Result<()> {
    let path = route::item(route::POOL_CLAIMS, lease);
    let claim: Claim = client.get(&path).await?;
    let selection = match &claim.state {
        ClaimState::Active { selection }
        | ClaimState::Reserved { selection }
        | ClaimState::Retiring { selection, .. } => Some(selection),
        ClaimState::Ended { selection, .. } => selection.as_ref(),
        ClaimState::Waiting { .. } => None,
    };
    let captured = selection
        .ok_or_else(|| Error::invalid("claim has no selected member; cancel it instead"))?;
    let release = ClaimRelease {
        expected_attempt: expected_attempt.unwrap_or(captured.attempt),
    };
    let released: Claim = client.post(&format!("{path}/release"), &release).await?;
    output::print_json(&released)?;
    Ok(())
}

async fn create(client: &Client, file: PathBuf, request: RequestArgs, json: bool) -> Result<()> {
    let request = CreateRequest {
        spec: Spec::read(&file)?,
        request_id: request.announce("pool", json),
    };
    let result: Inspection = client.post(route::POOLS, &request).await?;
    output::print_json(&result)?;
    Ok(())
}

async fn change(
    client: &Client,
    target: &str,
    request: RequestArgs,
    change: Change,
    json: bool,
) -> Result<()> {
    let request = ChangeRequest {
        request_id: request.announce("pool", json),
        change,
    };
    let path = format!("{}/mutate", route::select(route::POOLS, target)?);
    let result: Pool = client.post(&path, &request).await?;
    output::print_json(&result)?;
    Ok(())
}

async fn claim(
    client: &Client,
    target: &str,
    request: RequestArgs,
    lease_seconds: Option<u64>,
    wait_seconds: u64,
    json: bool,
) -> Result<()> {
    let request = ClaimRequest {
        request_id: request.announce("claim", json),
        lease_ms: lease_seconds.map(millis).transpose()?,
        wait_ms: millis(wait_seconds)?,
    };
    let path = format!("{}/claim", route::select(route::POOLS, target)?);
    let claim: Claim = client.post(&path, &request).await?;
    if !json {
        eprintln!("lease {}", claim.id);
    }

    output::show(json, &claim, |out| match &claim.state {
        ClaimState::Active { selection } => writeln!(out, "{}", selection.instance),
        _ => Ok(()),
    })?;
    match claim.state {
        ClaimState::Active { .. } => Ok(()),
        ClaimState::Ended { reason, .. } => {
            Err(Error::conflict(format!("claim ended: {reason:?}")))
        }
        ClaimState::Retiring { reason, .. } => {
            Err(Error::conflict(format!("claim is retiring: {reason:?}")))
        }
        _ => Err(Error::busy("claim remains pending; inspect its request ID")),
    }
}

fn millis(seconds: u64) -> Result<u64> {
    seconds
        .checked_mul(MILLIS_PER_SECOND)
        .ok_or_else(|| Error::invalid("duration is too large"))
}
