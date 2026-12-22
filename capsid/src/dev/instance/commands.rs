use std::{io::Write as _, num::NonZeroU16, path::PathBuf, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::ErrorReport;
use capsid_error::{Error, Result};
use capsid_host::Shutdown;
use capsid_model::{Instance, RequestId, Selector, api::route as api, dev::BOX};
use clap::Args;
use futures_util::future::try_join_all;
use tokio::time;

use crate::{
    dev::{
        Found,
        instance::{InstanceArgs, Target, awake_replica, target},
        preview,
        push::{self, git},
        quote, snapshot, tree_path,
    },
    instance::{exec, forward, shell},
    output::Output,
    route,
};

// How often `dev sync --watch` looks for changes, and how long the tree must
// stay unchanged before a push.
const WATCH_INTERVAL: Duration = Duration::from_millis(500);

const WATCH_SETTLE_DELAY: Duration = Duration::from_millis(300);

#[derive(Args)]
pub(crate) struct ExecArgs {
    #[command(flatten)]
    selected: InstanceArgs,

    #[arg(trailing_var_arg = true, required = true)]
    command: Vec<String>,
}

#[derive(Args)]
pub(crate) struct SyncArgs {
    #[command(flatten)]
    selected: InstanceArgs,

    #[arg(long, help = "Keep pushing each change until Ctrl-C")]
    watch: bool,
}

#[derive(Args)]
pub(crate) struct PullArgs {
    #[command(flatten)]
    selected: InstanceArgs,

    #[arg(help = "A path of the tree, relative to its root")]
    path: PathBuf,
}

#[derive(Args)]
pub(crate) struct ForwardArgs {
    #[command(flatten)]
    selected: InstanceArgs,

    #[arg(help = "Ports of the box; those in [dev] forward by default")]
    ports: Vec<NonZeroU16>,
}

#[derive(Args)]
pub(crate) struct OpenArgs {
    #[command(flatten)]
    selected: InstanceArgs,

    #[arg(help = "A port in [dev] forward; the first one by default")]
    port: Option<NonZeroU16>,

    #[arg(long, help = "Only prints the link, for a browser on another machine")]
    print: bool,
}

// The box's instance, awake.
async fn find_box(target: &Target) -> Result<Instance> {
    match awake_replica(&target.client, &BOX.parse()?).await {
        Ok(Some(instance)) => Ok(instance),
        Ok(None) => Err(Error::precondition_failed(format!(
            "the box of {} is not running; run `capsid dev up`",
            target.path
        ))),
        Err(error) if error.is_not_found() => Err(Error::not_found(format!(
            "{} has no box; run `capsid dev up`",
            target.path
        ))),
        Err(error) => Err(error),
    }
}

pub(crate) async fn exec(
    client: &Client,
    found: &Found,
    args: ExecArgs,
    output: Output,
) -> Result<ExitCode> {
    let target = target(client, args.selected.instance).await?;
    let box_ = find_box(&target).await?;
    push::push(&target.client, &target.path, found, &box_, output).await?;
    exec::terminal(&target.client, &box_, args.command).await
}

pub(crate) async fn login(
    client: &Client,
    found: &Found,
    selected: InstanceArgs,
    output: Output,
) -> Result<ExitCode> {
    let args = ExecArgs {
        selected,
        command: shell::command("if command -v bash >/dev/null; then exec bash -l; fi; exec sh -l"),
    };
    exec(client, found, args, output).await
}

// Finds the box again for each push, since a sleep and a new revision each
// give it a new attempt.
pub(crate) async fn push_to_box(target: &Target, found: &Found, output: Output) -> Result<()> {
    let box_ = find_box(target).await?;
    push::push(&target.client, &target.path, found, &box_, output).await?;
    Ok(())
}

pub(crate) async fn sync(
    client: &Client,
    found: &Found,
    args: SyncArgs,
    output: Output,
) -> Result<ExitCode> {
    let target = target(client, args.selected.instance).await?;
    if !args.watch {
        push_to_box(&target, found, output).await?;
        return Ok(ExitCode::SUCCESS);
    }

    let exclude = found.file.sync.exclude.clone();
    // Before the push, so that an edit made during it is pushed next.
    let mut pushed = snapshot::fingerprint(&found.root, &exclude)?;
    push_to_box(&target, found, output).await?;
    let mut shutdown = Shutdown::listen()?;
    output.progress(format_args!(
        "watching {}; Ctrl-C stops",
        found.root.display()
    ));
    loop {
        tokio::select! {
            () = shutdown.requested() => return Ok(ExitCode::SUCCESS),
            () = time::sleep(WATCH_INTERVAL) => {}
        }

        let mut current = snapshot::fingerprint(&found.root, &exclude)?;
        if current == pushed {
            continue;
        }

        // Wait for the editor to finish writing.
        loop {
            time::sleep(WATCH_SETTLE_DELAY).await;
            let settled = snapshot::fingerprint(&found.root, &exclude)?;
            if settled == current {
                break;
            }

            current = settled;
        }

        match push_to_box(&target, found, output).await {
            Ok(()) => pushed = current,
            Err(error) => eprintln!("push failed: {}", error.report()),
        }
    }
}

pub(crate) async fn pull(
    client: &Client,
    found: &Found,
    args: PullArgs,
    output: Output,
) -> Result<ExitCode> {
    let relative = args
        .path
        .to_str()
        .ok_or_else(|| Error::invalid("the path to pull is not UTF-8"))?
        .trim_end_matches('/')
        .to_owned();
    tree_path(&relative, "the path to pull")?;
    let target = target(client, args.selected.instance).await?;
    let box_ = find_box(&target).await?;
    let source = format!("{}/{relative}", found.file.environment.working_directory);
    let destination = found.root.join(&relative);
    let receipt = target
        .client
        .copy_out(
            &api::instance_files(box_.id),
            RequestId::new(),
            Some(box_.attempt),
            source.into_bytes(),
            &destination,
        )
        .await?;
    output.show(&receipt, |out| {
        writeln!(
            out,
            "pulled {} entries ({} bytes) into {}",
            receipt.entries,
            receipt.bytes,
            destination.display()
        )
    })?;
    Ok(ExitCode::SUCCESS)
}

// The box's changes to the pushed tree as a patch on standard output.
pub(crate) async fn diff(
    client: &Client,
    found: &Found,
    selected: InstanceArgs,
) -> Result<ExitCode> {
    let target = target(client, selected.instance).await?;
    let box_ = find_box(&target).await?;
    let root = &found.file.environment.working_directory;
    let git = git(root);
    let script = format!(
        "command -v git >/dev/null || {{ echo 'the box has no git' >&2; exit 1; }}\ncd {}\n{git} add -A -N\n{git} diff --binary",
        quote(root)
    );
    exec::terminal(&target.client, &box_, shell::script(script)).await
}

pub(crate) async fn forward(
    client: &Client,
    found: &Found,
    args: ForwardArgs,
    output: Output,
) -> Result<ExitCode> {
    let ports = if args.ports.is_empty() {
        found.file.dev.forward.clone()
    } else {
        args.ports
    };
    if ports.is_empty() {
        return Err(Error::invalid(
            "name the ports to forward, or list them in [dev] forward",
        ));
    }

    let target = target(client, args.selected.instance).await?;
    let box_ = find_box(&target).await?;
    let selector: Selector = box_.id.to_string().parse()?;
    try_join_all(ports.into_iter().map(|port| {
        let ports = forward::Ports {
            local: port.get(),
            guest: port,
        };
        forward::forward(&target.client, &selector, ports, output)
    }))
    .await?;
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn open(
    client: &Client,
    found: &Found,
    args: OpenArgs,
    output: Output,
) -> Result<ExitCode> {
    let port = args
        .port
        .or_else(|| found.file.dev.forward.first().copied())
        .ok_or_else(|| Error::invalid("list the ports to open in [dev] forward"))?;
    let target = target(client, args.selected.instance).await?;
    let url = preview::url(&target.client, port).await?;
    route::open_url(url, args.print, client, output).await
}
