use std::{io::Write as _, path::PathBuf, process::ExitCode, time::Duration};

use capsid_authority::ControllerStatus;
use capsid_client::{Client, Result as ClientResult};
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_model::{
    IdempotentRequest, NodeId, RequestId,
    api::route,
    cluster_file::HostRole,
    drain::{DrainRequest, Inspection as Drain, Phase},
    failure::LostWorker,
};
use clap::Args;
use futures_util::future::try_join_all;
use serde::Serialize;

use crate::{
    cli::parse,
    cluster_up::{
        Hosts, SshConfig,
        cluster::{self, Controllers},
        host::Remote,
    },
    install::{layout::COMMAND_LINK, unit::unit_name},
    output::Output,
    wait,
};

// The program that `capsid install` linked, which removes what it made.
const UNINSTALL: [&str; 4] = [COMMAND_LINK, "uninstall", "--purge", "--yes"];

#[derive(Args)]
pub(crate) struct DownArgs {
    #[arg(help = "The cluster file, such as cluster.toml")]
    file: PathBuf,

    #[arg(
        long,
        conflicts_with = "purge",
        help = "Take only this host out: drain it, remove it from the cluster, and remove Capsid from it"
    )]
    host: Option<String>,

    #[arg(
        long,
        requires = "yes",
        help = "Also stop every sandbox, and remove Capsid and its state from every host"
    )]
    purge: bool,

    #[arg(long, help = "Confirm --purge, which can't be undone")]
    yes: bool,

    #[arg(
        long,
        default_value = "300s",
        value_parser = parse::duration,
        help = "How long --host waits for the host's work to leave"
    )]
    timeout: Duration,

    #[command(flatten)]
    ssh: SshConfig,
}

#[derive(Serialize)]
struct Removed<'a> {
    hosts: Vec<&'a str>,
    purged: bool,
}

pub(crate) async fn down(args: DownArgs, output: Output) -> Result<ExitCode> {
    let hosts = Hosts::reach(&args.file, args.ssh, output).await?;
    let purged = args.purge || args.host.is_some();
    let names = if let Some(name) = &args.host {
        remove(&hosts, name, args.timeout, output).await?;
        vec![name.as_str()]
    } else {
        // Workers first, so that they can still tell the controllers.
        for role in [HostRole::Worker, HostRole::Controller] {
            stop(&hosts, role, args.purge).await?;
        }
        hosts
            .file
            .hosts
            .iter()
            .map(|host| host.name.as_str())
            .collect()
    };
    let removed = Removed {
        hosts: names,
        purged,
    };
    output.show(&removed, |out| match (&args.host, purged) {
        (Some(name), _) => writeln!(
            out,
            "removed {name} from the cluster; take it out of {} too",
            args.file.display()
        ),
        (None, true) => writeln!(out, "removed Capsid from every host"),
        (None, false) => writeln!(
            out,
            "stopped the daemons; sandboxes keep running, and capsid cluster up starts the daemons again"
        ),
    })?;
    Ok(ExitCode::SUCCESS)
}

async fn stop(hosts: &Hosts, role: HostRole, purge: bool) -> Result<()> {
    try_join_all(
        hosts
            .file
            .hosts
            .iter()
            .zip(&hosts.remotes)
            .zip(&hosts.probes)
            .filter(|((host, _), probe)| host.role == role && probe.current.is_some())
            .map(|((_, remote), probe)| async move {
                if purge {
                    remote.run(&UNINSTALL).await?;
                } else if probe.unit_digest.is_some() {
                    remote
                        .run(&["systemctl", "disable", "--now", "--quiet", unit_name(role)])
                        .await?;
                }
                Ok::<_, Error>(())
            }),
    )
    .await?;
    Ok(())
}

// Takes one host out of a cluster that runs on.
async fn remove(hosts: &Hosts, name: &str, timeout: Duration, output: Output) -> Result<()> {
    let index = hosts
        .file
        .hosts
        .iter()
        .position(|host| host.name.as_str() == name)
        .ok_or_else(|| Error::not_found(format!("the file has no host {name}")))?;
    let host = &hosts.file.hosts[index];
    let remote = &hosts.remotes[index];
    let probe = &hosts.probes[index];
    let mut controllers = Controllers::default();
    for ((host, remote), probe) in hosts
        .file
        .hosts
        .iter()
        .zip(&hosts.remotes)
        .zip(&hosts.probes)
    {
        if host.role == HostRole::Controller && probe.joined == Some(HostRole::Controller) {
            controllers.add(remote)?;
        }
    }

    match probe.joined {
        // It never joined, or a run before this one took it out.
        None => {}
        Some(HostRole::Worker) => {
            let node = probe
                .record
                .as_ref()
                .and_then(|record| record.node)
                .ok_or_else(|| {
                    Error::precondition_failed(format!(
                        "{name} has no record of its node; run capsid cluster up first"
                    ))
                })?;
            let leader = controllers.leader().await?;
            cluster::check_worker(&cluster::nodes(&leader).await?, node, host)?;
            output.progress(format_args!("draining {name}"));
            drain(&leader, node, timeout).await?;
            remote.run(&UNINSTALL).await?;
            forget(&leader, node).await?;
            return Ok(());
        }
        Some(HostRole::Controller) => {
            let status = controllers.member(name).await?;
            if status.voters == [status.member] {
                return Err(Error::conflict(format!(
                    "{name} is the cluster's only controller; capsid cluster down FILE --purge --yes removes the cluster"
                )));
            }

            let node = controllers.settle(name).await?;
            if host.worker {
                output.progress(format_args!("draining {name}"));
                drain(&controllers.leader().await?, node, timeout).await?;
            }

            output.progress(format_args!("removing {name} from the controllers"));
            remove_member(&mut controllers, remote, status.member).await?;
            remote.run(&UNINSTALL).await?;
            if host.worker {
                forget(&controllers.leader().await?, node).await?;
            }
            return Ok(());
        }
    }

    if probe.current.is_some() {
        remote.run(&UNINSTALL).await?;
    }
    Ok(())
}

// A leader that removes itself steps down halfway, so the request goes to the
// next leader once more, which finishes it.
async fn remove_member(controllers: &mut Controllers, remote: &Remote, member: u64) -> Result<()> {
    let path = route::cluster_controller_remove(member);
    let first: ClientResult<ControllerStatus> = controllers.leader().await?.post_empty(&path).await;
    controllers.remove(&remote.name);
    if first.is_err() {
        let _: ControllerStatus = controllers.leader().await?.post_empty(&path).await?;
    }
    Ok(())
}

async fn drain(leader: &Client, node: NodeId, timeout: Duration) -> Result<()> {
    let path = route::cluster_node_drain(node);
    let request = DrainRequest {
        request_id: RequestId::new(),
        timeout_ms: millis(timeout),
    };
    let _: Drain = leader.post(&path, &request).await?;
    let drain = wait::poll(timeout, async || {
        let drain: Drain = leader.get(&path).await?;
        Ok((drain.phase != Phase::Draining).then_some(drain))
    })
    .await?;
    if drain.is_some_and(|drain| drain.phase == Phase::Drained) {
        return Ok(());
    }
    Err(Error::precondition_failed(format!(
        "work is still on the host; capsid cluster drain-status {node} says what, and capsid cluster resume {node} lets it take work again"
    )))
}

async fn forget(leader: &Client, node: NodeId) -> Result<()> {
    let request = IdempotentRequest {
        request_id: RequestId::new(),
    };
    let _: LostWorker = leader
        .post(&route::cluster_node_forget(node), &request)
        .await?;
    Ok(())
}
