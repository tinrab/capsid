use std::{io::Write, path::PathBuf, process::ExitCode};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, RequestId,
    api::{ClaimRelease, route},
    pool::{
        Change, ChangeRequest, Claim, ClaimRequest, ClaimState, CreateRequest, Inspection, Pool,
    },
};
use capsid_workload::pool::read_definition;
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

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        Command::Create { file, request } => create(client, file, request, json).await?,
        Command::Ls => {
            let result: Vec<Pool> = client.get(route::POOLS).await?;
            output::describe(json, &result)?;
        }
        Command::Inspect(args) => {
            let result: Inspection = client
                .get(&route::pool(route::selector(&args.target)?))
                .await?;
            output::describe(json, &result)?;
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
            let result: Claim = client.get(&route::claim(lease)).await?;
            output::describe(json, &result)?;
        }
        Command::Release {
            lease,
            expected_attempt,
        } => release(client, lease, expected_attempt, json).await?,
        Command::Cancel { lease } => {
            let path = route::claim_cancel(lease);
            let result: Claim = client.post(&path, &()).await?;
            output::describe(json, &result)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn release(
    client: &Client,
    lease: RequestId,
    expected_attempt: Option<AttemptId>,
    json: bool,
) -> Result<()> {
    let path = route::claim(lease);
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
    let released: Claim = client.post(&route::claim_release(lease), &release).await?;
    output::describe(json, &released)?;
    Ok(())
}

async fn create(client: &Client, file: PathBuf, request: RequestArgs, json: bool) -> Result<()> {
    let request = CreateRequest {
        spec: read_definition(&file)?,
        request_id: request.announce("pool", json),
    };
    let result: Inspection = client.post(route::POOLS, &request).await?;
    output::describe(json, &result)?;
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
    let path = route::pool_mutate(route::selector(target)?);
    let result: Pool = client.post(&path, &request).await?;
    output::describe(json, &result)?;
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
    let path = route::pool_claim(route::selector(target)?);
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
