use std::{collections::BTreeMap, fs, io::Write, path::PathBuf, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, RequestId, Selector, Validate as _,
    api::{ClaimRelease, route},
    pool::{
        Change, ChangeRequest, Claim, ClaimRequest, ClaimState, DeployRequest, Inspection, Pool,
        RenewRequest, Spec,
    },
};
use capsid_protocol::{
    claim::Settings,
    identity::{Delivery, TokenFile},
    secrets,
};
use clap::{Args, Subcommand};

use crate::{
    build::build_manifest,
    cli::{PlacementArgs, RequestArgs, TargetArgs, parse},
    definition::read_manifest,
    output::{Output, Table},
    secret,
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Create a pool, or change the one with the file's name")]
    Deploy {
        file: PathBuf,

        #[arg(
            long,
            help = "Replace all waiting members at once, rather than one at a time"
        )]
        recreate: bool,

        #[command(flatten)]
        placement: PlacementArgs,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "List the pools")]
    Ls,

    #[command(about = "Show a pool with its members")]
    Inspect(TargetArgs),

    #[command(about = "Start no new sandboxes in a pool")]
    Pause {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Fill a paused pool again")]
    Resume {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Change how many sandboxes wait in a pool and how many it may have")]
    Resize {
        target: Selector,

        #[arg(long, help = "How many sandboxes wait for a claim")]
        ready: u16,

        #[arg(
            long,
            help = "How many sandboxes the pool may have, claimed ones included"
        )]
        max_total: u16,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Remove a pool once its claims ended, or at once with --force")]
    Rm {
        target: Selector,

        #[arg(long, help = "Stop the claimed sandboxes too")]
        force: bool,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Take a sandbox from a pool under a lease, and print its instance")]
    Claim {
        target: Selector,

        #[arg(
            long,
            value_parser = parse::duration,
            help = "How long the claim holds its member, such as 10m; the pool's default without one"
        )]
        lease: Option<Duration>,

        #[arg(
            long,
            value_parser = parse::duration,
            help = "How long the claim waits for a ready member, such as 30s; a minute without one"
        )]
        wait: Option<Duration>,

        #[command(flatten)]
        settings: Box<SettingsArgs>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Start a claim's lease anew")]
    Renew {
        lease: RequestId,

        #[arg(
            long = "lease",
            value_name = "DURATION",
            value_parser = parse::duration,
            help = "How long the lease lasts from now on, such as 10m; as long as before without one"
        )]
        length: Option<Duration>,
    },

    #[command(about = "Show a claim")]
    Lease { lease: RequestId },

    #[command(about = "End a claim, which removes its sandbox")]
    Release {
        lease: RequestId,

        #[arg(
            long,
            help = "Release only while the claim's sandbox runs this attempt"
        )]
        expected_attempt: Option<AttemptId>,
    },

    #[command(about = "Cancel a claim, whether or not it has its sandbox yet")]
    Cancel { lease: RequestId },
}

// What a claim brings to its sandbox.
#[derive(Args)]
pub(crate) struct SettingsArgs {
    #[arg(
        short = 'e',
        long = "env",
        value_name = "NAME=VALUE",
        help = "A variable for the commands that start in the sandbox"
    )]
    environment: Vec<String>,

    #[arg(
        long = "secret-env",
        value_name = "ENV=SECRET[@REVISION]",
        help = "A variable whose value is a secret of the project"
    )]
    secret_environment: Vec<String>,

    #[arg(
        long = "secret-file",
        value_name = "FILE=SECRET[@REVISION]",
        help = "A secret as a file under /run/capsid/secrets"
    )]
    secret_files: Vec<String>,

    #[arg(
        long = "credential",
        value_name = "NAME=ISSUER",
        help = "A database user the issuer creates for the claim, in /run/capsid/credentials/NAME"
    )]
    credentials: Vec<String>,

    #[arg(
        long = "identity-token",
        value_name = "NAME=AUDIENCE",
        help = "A token for AUDIENCE in /run/capsid/identity/NAME.jwt, which the guest agent renews"
    )]
    identity_tokens: Vec<TokenFile>,

    #[arg(
        long,
        help = "An X.509 certificate naming the sandbox's SPIFFE ID, under /run/capsid/identity"
    )]
    identity_certificate: bool,

    #[arg(
        long = "file",
        value_name = "GUEST_PATH=FILE",
        help = "A small text file to write in the sandbox; copy larger ones with `capsid cp`"
    )]
    files: Vec<String>,

    #[arg(
        long = "label",
        value_name = "KEY=VALUE",
        value_parser = parse::label,
        help = "Say what the claim is for, in `capsid pool inspect`"
    )]
    labels: Vec<(String, String)>,

    #[arg(long, help = "Take the sandbox off the network that the pool allows")]
    no_egress: bool,
}

impl SettingsArgs {
    fn fill(self, request: &mut ClaimRequest) -> Result<()> {
        let mut files = BTreeMap::new();
        for file in self.files {
            let (guest, host) = parse::pair(&file, "--file", "GUEST_PATH=FILE")?;
            files.insert(guest.to_owned(), fs::read_to_string(host)?);
        }

        request.labels = self
            .labels
            .into_iter()
            .collect::<BTreeMap<_, _>>()
            .try_into()?;
        request.no_egress = self.no_egress;
        request.settings = Settings {
            environment: parse::variables("--env", self.environment)?,
            secrets: secrets::Delivery {
                environment: secret::parse_bindings("--secret-env", self.secret_environment)?,
                files: secret::parse_bindings("--secret-file", self.secret_files)?,
                credentials: secret::parse_credentials(self.credentials)?,
            },
            identity: Delivery {
                tokens: self.identity_tokens,
                certificate: self.identity_certificate,
                certificates: Vec::new(),
            },
            files,
        };
        Ok(request.validate()?)
    }
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Deploy {
            file,
            recreate,
            placement,
            request,
        } => deploy(client, file, recreate, placement, request, output).await?,
        Command::Ls => {
            let pools: Vec<Pool> = client.get(route::POOLS).await?;
            let mut table = Table::listing(client, "NAME\tSTATE\tREADY\tMAX TOTAL\tIMAGE").await?;
            for pool in &pools {
                table.project_row(
                    pool.project,
                    format_args!(
                        "{}\t{}\t{}\t{}\t{}",
                        pool.spec.name,
                        pool.state,
                        pool.spec.ready,
                        pool.spec.max_total,
                        pool.sandbox.image,
                    ),
                );
            }

            output.table(&pools, table)?;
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
            settings,
        } => {
            let mut request = ClaimRequest {
                lease_ms: lease.map(millis),
                wait_ms: wait.map(millis),
                ..ClaimRequest::new(request.announce("claim", output))
            };
            settings.fill(&mut request)?;
            claim(client, &target, &request, output).await?;
        }
        Command::Lease { lease } => {
            let result: Claim = client.get(&route::claim(lease)).await?;
            output.describe(&result)?;
        }
        Command::Renew { lease, length } => {
            let request = RenewRequest {
                lease_ms: length.map(millis),
            };
            let claim: Claim = client.post(&route::claim_renew(lease), &request).await?;
            finish(&claim, output)?;
        }
        Command::Release {
            lease,
            expected_attempt,
        } => release(client, lease, expected_attempt, output).await?,
        Command::Cancel { lease } => {
            let claim: Claim = client.post_empty(&route::claim_cancel(lease)).await?;
            output.line(&claim, claim.id)?;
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
    let captured = claim
        .selection()
        .ok_or_else(|| Error::invalid("claim has no selected member; cancel it instead"))?;
    let release = ClaimRelease {
        expected_attempt: expected_attempt.unwrap_or(captured.attempt),
    };
    let released: Claim = client.post(&route::claim_release(lease), &release).await?;
    output.line(&released, released.id)?;
    Ok(())
}

async fn deploy(
    client: &Client,
    file: PathBuf,
    recreate: bool,
    placement: PlacementArgs,
    request: RequestArgs,
    output: Output,
) -> Result<()> {
    let (mut spec, build): (Spec, _) = read_manifest(&file)?;
    spec.placement = placement.over(spec.placement)?;
    if let Some(build) = build {
        spec.image = build_manifest(client, &spec.image, build, output).await?;
    }

    let request = DeployRequest {
        spec,
        recreate,
        request_id: request.announce("pool deploy", output),
    };
    let deployed: Inspection = client.post(route::POOLS, &request).await?;
    output.line(&deployed, &deployed.pool.spec.name)?;
    Ok(())
}

async fn change(
    client: &Client,
    target: &Selector,
    request: RequestArgs,
    change: Change,
    output: Output,
) -> Result<()> {
    let what = match change {
        Change::Remove { .. } => "pool removal",
        _ => "pool change",
    };
    let request = ChangeRequest {
        request_id: request.announce(what, output),
        change,
    };
    let pool: Pool = client.post(&route::pool(target), &request).await?;
    output.line(&pool, &pool.spec.name)?;
    Ok(())
}

async fn claim(
    client: &Client,
    target: &Selector,
    request: &ClaimRequest,
    output: Output,
) -> Result<()> {
    let claim: Claim = client.post(&route::pool_claim(target), request).await?;
    output.progress(format_args!("lease {}", claim.id));
    finish(&claim, output)
}

fn finish(claim: &Claim, output: Output) -> Result<()> {
    output.show(claim, |out| match &claim.state {
        ClaimState::Active { selection, .. } => writeln!(out, "{}", selection.instance),
        _ => Ok(()),
    })?;
    match claim.state {
        ClaimState::Active { .. } => Ok(()),
        ClaimState::Retiring { reason, .. } | ClaimState::Ended { reason, .. } => {
            Err(Error::conflict(match &claim.detail {
                Some(detail) => format!("claim ended: {reason}: {detail}"),
                None => format!("claim ended: {reason}"),
            }))
        }
        _ => Err(Error::busy("claim remains pending; inspect its request ID")),
    }
}
