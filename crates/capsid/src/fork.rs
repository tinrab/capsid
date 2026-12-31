use std::{io::Write, num::NonZeroU16, time::Duration};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    Instance, InstanceId, Name, Selector,
    api::route,
    fork::{Fork, ForkRequest, State},
};
use clap::Args;

use crate::{
    cli::{PlacementArgs, RequestArgs, TimeoutArgs},
    gradual,
    output::Output,
    wait,
};

// A fork on another worker waits while the checkpoint travels there through
// the controllers.
const FORK_TIMEOUT: Duration = Duration::from_secs(600);

// What forks of a sandbox and of a checkpoint have in common.
#[derive(Args)]
struct ForkOptions {
    #[arg(
        long = "name",
        required = true,
        help = "The new sandbox's name; repeat it to start several, which all start or none"
    )]
    names: Vec<Name>,

    #[arg(
        long,
        value_name = "N",
        help = "Start N forks, named after the one `--name` with -1 to -N added"
    )]
    count: Option<NonZeroU16>,

    #[command(flatten)]
    placement: PlacementArgs,

    #[arg(
        long,
        help = "Any online worker that can run the forks; by default they start beside their source"
    )]
    anywhere: bool,

    #[arg(
        long,
        help = "A private network the forks join in the source's place, providing its services; by default they only call the source's"
    )]
    network: Option<Selector>,

    #[arg(
        long = "append-ledger",
        value_name = "NAME",
        help = "A ledger that the source binds and the forks may append to as well; by default they only read its ledgers"
    )]
    append_ledgers: Vec<Name>,

    #[command(flatten)]
    request: RequestArgs,
}

impl ForkOptions {
    fn request(self, output: Output) -> Result<ForkRequest> {
        let placement = (self.anywhere || !self.placement.is_empty())
            .then(|| self.placement.rules())
            .transpose()?;
        Ok(ForkRequest {
            request_id: self.request.announce("fork", output),
            names: fork_names(self.names, self.count)?,
            placement,
            network: self.network.as_ref().map(Selector::to_string),
            append_ledgers: self.append_ledgers,
            queued: false,
        })
    }
}

#[derive(Args)]
pub(crate) struct SandboxArgs {
    #[arg(help = "The sandbox to copy, which keeps running")]
    target: Selector,

    #[command(flatten)]
    options: ForkOptions,

    #[command(flatten)]
    timeout: TimeoutArgs,
}

#[derive(Args)]
pub(crate) struct CheckpointArgs {
    target: Selector,

    #[command(flatten)]
    options: ForkOptions,

    #[command(flatten)]
    timeout: TimeoutArgs,

    #[arg(
        long,
        conflicts_with = "timeout",
        help = "Start the forks that have room, and the others as sandboxes stop or sleep; those that run stay, also when another fails or the command is interrupted"
    )]
    gradually: bool,
}

fn fork_names(names: Vec<Name>, count: Option<NonZeroU16>) -> Result<Vec<Name>> {
    let Some(count) = count else {
        return Ok(names);
    };
    let [name] = names.as_slice() else {
        return Err(Error::invalid("--count takes one --name"));
    };
    (1..=count.get())
        .map(|number| Ok(format!("{name}-{number}").parse()?))
        .collect()
}

pub(crate) async fn run_sandbox(client: &Client, args: SandboxArgs, output: Output) -> Result<()> {
    let route = route::instance_fork(&args.target);
    let request = args.options.request(output)?;
    let fork = start(client, &route, &request, args.timeout.or(FORK_TIMEOUT)).await?;
    show(client, &fork.instances, output).await
}

pub(crate) async fn run_checkpoint(
    client: &Client,
    args: CheckpointArgs,
    output: Output,
) -> Result<()> {
    let route = route::checkpoint_fork(&args.target);
    let request = args.options.request(output)?;
    if args.gradually {
        let started = gradual::start_forks(client, route, request, output).await?;
        return show(client, &started, output).await;
    }

    let fork = start(client, &route, &request, args.timeout.or(FORK_TIMEOUT)).await?;
    show(client, &fork.instances, output).await
}

async fn show(client: &Client, ids: &[InstanceId], output: Output) -> Result<()> {
    let mut forks: Vec<Instance> = client.list(route::INSTANCES).await?;
    forks.retain(|instance| ids.contains(&instance.id));
    forks.sort_by_key(|instance| ids.iter().position(|id| *id == instance.id));
    output.show(&forks, |out| {
        for fork in &forks {
            writeln!(out, "{}", fork.spec.name)?;
        }
        Ok(())
    })?;
    Ok(())
}

// Starts every fork and waits until they run, or leaves none.
async fn start(
    client: &Client,
    route: &str,
    request: &ForkRequest,
    timeout: Duration,
) -> Result<Fork> {
    let first: Fork = client.post(route, request).await?;
    let id = request.request_id;
    let mut observed = wait::Observed::new(client, route::fork(id), first);
    wait::until_changed(
        client,
        timeout,
        async || settled(observed.next().await?),
        || format!("the forks are still starting; retry with --request-id {id}"),
    )
    .await
}

// The fork once all of it runs, and why if nothing of it does.
pub(crate) fn settled(fork: Fork) -> Result<Option<Fork>> {
    match fork.state {
        State::Failed { category, reason } => Err(Error::failure(category, reason)),
        State::Started => Ok(Some(fork)),
        State::Capturing | State::Starting | State::Undoing { .. } => Ok(None),
    }
}
