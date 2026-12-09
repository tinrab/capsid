use std::{io::Write, path::PathBuf, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, RequestId, Selector,
    api::{ClaimRelease, route},
    pool::{
        Change, ChangeRequest, Claim, ClaimRequest, ClaimState, CreateRequest, Inspection, Pool,
        Spec,
    },
};
use clap::Subcommand;

use crate::{
    cli::{PlacementArgs, RequestArgs, TargetArgs, parse},
    definition::read_definition,
    output::Output,
};

#[derive(Subcommand)]
pub(crate) enum Command {
    Create {
        file: PathBuf,

        #[command(flatten)]
        placement: PlacementArgs,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls,

    Inspect(TargetArgs),

    Pause {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,
    },

    Resume {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,
    },

    Resize {
        target: Selector,

        #[arg(long)]
        ready: u16,

        #[arg(long)]
        max_total: u16,

        #[command(flatten)]
        request: RequestArgs,
    },

    Rm {
        target: Selector,

        #[arg(long)]
        force: bool,

        #[command(flatten)]
        request: RequestArgs,
    },

    Claim {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,

        #[arg(
            long,
            value_parser = parse::duration,
            help = "How long the claim holds its member, such as 10m; the pool's default without one"
        )]
        lease: Option<Duration>,

        #[arg(
            long,
            default_value = "0s",
            value_parser = parse::duration,
            help = "How long the claim waits for a ready member, such as 30s"
        )]
        wait: Duration,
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

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Create {
            file,
            placement,
            request,
        } => create(client, file, placement, request, output).await?,
        Command::Ls => {
            let result: Vec<Pool> = client.get(route::POOLS).await?;
            output.describe(&result)?;
        }
        Command::Inspect(args) => {
            let result: Inspection = client.get(&route::pool(&args.target)).await?;
            output.describe(&result)?;
        }
        Command::Pause { target, request } => {
            change(client, &target, request, Change::Pause, output).await?;
        }
        Command::Resume { target, request } => {
            change(client, &target, request, Change::Resume, output).await?;
        }
        Command::Resize {
            target,
            ready,
            max_total,
            request,
        } => {
            let capacity = Change::Capacity { ready, max_total };
            change(client, &target, request, capacity, output).await?;
        }
        Command::Rm {
            target,
            force,
            request,
        } => change(client, &target, request, Change::Remove { force }, output).await?,
        Command::Claim {
            target,
            request,
            lease,
            wait,
        } => claim(client, &target, request, lease, wait, output).await?,
        Command::Lease { lease } => {
            let result: Claim = client.get(&route::claim(lease)).await?;
            output.describe(&result)?;
        }
        Command::Release {
            lease,
            expected_attempt,
        } => release(client, lease, expected_attempt, output).await?,
        Command::Cancel { lease } => {
            let result: Claim = client.post_empty(&route::claim_cancel(lease)).await?;
            output.describe(&result)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn release(
    client: &Client,
    lease: RequestId,
    expected_attempt: Option<AttemptId>,
    output: Output,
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
    output.describe(&released)?;
    Ok(())
}

async fn create(
    client: &Client,
    file: PathBuf,
    placement: PlacementArgs,
    request: RequestArgs,
    output: Output,
) -> Result<()> {
    let mut spec: Spec = read_definition(&file)?;
    spec.placement = placement.over(spec.placement)?;
    let request = CreateRequest {
        spec,
        request_id: request.announce("pool", output),
    };
    let result: Inspection = client.post(route::POOLS, &request).await?;
    output.describe(&result)?;
    Ok(())
}

async fn change(
    client: &Client,
    target: &Selector,
    request: RequestArgs,
    change: Change,
    output: Output,
) -> Result<()> {
    let request = ChangeRequest {
        request_id: request.announce("pool", output),
        change,
    };
    let path = route::pool_mutate(target);
    let result: Pool = client.post(&path, &request).await?;
    output.describe(&result)?;
    Ok(())
}

async fn claim(
    client: &Client,
    target: &Selector,
    request: RequestArgs,
    lease: Option<Duration>,
    wait: Duration,
    output: Output,
) -> Result<()> {
    let request = ClaimRequest {
        request_id: request.announce("claim", output),
        lease_ms: lease.map(millis),
        wait_ms: millis(wait),
    };
    let claim: Claim = client.post(&route::pool_claim(target), &request).await?;
    output.progress(format_args!("lease {}", claim.id));
    output.show(&claim, |out| match &claim.state {
        ClaimState::Active { selection } => writeln!(out, "{}", selection.instance),
        _ => Ok(()),
    })?;
    match claim.state {
        ClaimState::Active { .. } => Ok(()),
        ClaimState::Ended { reason, .. } => Err(Error::conflict(format!("claim ended: {reason}"))),
        ClaimState::Retiring { reason, .. } => {
            Err(Error::conflict(format!("claim is retiring: {reason}")))
        }
        _ => Err(Error::busy("claim remains pending; inspect its request ID")),
    }
}
