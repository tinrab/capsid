mod layout;
mod packages;
mod record;
mod release;
mod unit;

use std::{
    fs::{self, DirBuilder},
    io::{self, Write as _},
    net::SocketAddr,
    os::unix::fs::DirBuilderExt as _,
    path::{Path, PathBuf},
    process::{ExitCode, Stdio},
};

use capsid_client::DEFAULT_SOCKET;
use capsid_core::{IgnoreNotFound as _, files::atomic_write_at};
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, secret::SealingKey};
use capsid_model::cluster::Role as MemberRole;
use clap::Args;
use rustix::fs::{CWD, Mode, OFlags, openat};
use serde::{Deserialize, Serialize};
use tokio::process::Command;

use crate::{
    cli::parse,
    install::{
        layout::{
            COMMAND_LINK, CONTROLLER_STATE, CONTROLLER_UNIT, CURRENT_BIN, CURRENT_CAPSID,
            CURRENT_GUEST_ASSETS, ETC, FORWARDING, HOST_RECORD, OPT, RELEASES, SEAL_FILE, STORAGE,
            SYSTEM_PATH, UNITS, WORKER_STATE, WORKER_UNIT,
        },
        record::HostRecord,
        unit::{Edge, Role, Setup},
    },
    output::Output,
    service::{self, systemctl},
};

const UNIT_MODE: u32 = 0o644;

const PRIVATE_DIRECTORY: u32 = 0o700;

// The attempts' transient units, which outlive the daemon.
const ATTEMPT_UNITS: &str = "capsid-vm-*.service";

const PUBLISHER_UNITS: &str = "capsid-publisher-*.service";

#[derive(Args)]
pub(crate) struct InstallArgs {
    #[arg(
        long,
        conflicts_with_all = [
            "join",
            "api_listen",
            "ssh_listen",
            "labels",
            "taints",
            "edge",
            "no_worker",
            "args",
        ],
        help = "Only receive a release: read its archive from standard input, check it, and keep it under /opt/capsid/releases"
    )]
    receive: bool,

    #[arg(
        long,
        value_name = "FILE",
        conflicts_with_all = ["api_listen", "ssh_listen", "no_worker"],
        help = "Join a cluster as a worker with an enrollment file from capsid cluster token; the host then runs capsid-worker.service"
    )]
    join: Option<PathBuf>,

    #[arg(
        long,
        requires = "join",
        help = "Where the other hosts reach this worker, such as 10.0.0.11:7001"
    )]
    ingress_endpoint: Option<SocketAddr>,

    #[arg(
        long,
        help = "Serve the API over TLS at this address once the host is a cluster controller"
    )]
    api_listen: Option<SocketAddr>,

    #[arg(long, help = "Serve SSH to sandboxes at this address")]
    ssh_listen: Option<SocketAddr>,

    #[arg(long = "label", value_parser = parse::label, help = "A label of this host's worker, as KEY=VALUE")]
    labels: Vec<(String, String)>,

    #[arg(
        long = "taint",
        value_parser = parse::label,
        help = "A taint of this host's worker, as KEY=VALUE"
    )]
    taints: Vec<(String, String)>,

    #[arg(
        long,
        help = "Serve the routes of every project at this address, such as 0.0.0.0:443"
    )]
    edge: Option<SocketAddr>,

    #[arg(
        long,
        requires = "edge",
        help = "Serve certificates the leader gets from the cluster's ACME CA"
    )]
    edge_acme: bool,

    #[arg(
        long,
        conflicts_with_all = ["labels", "taints", "edge"],
        help = "Run only a controller; instances go to the cluster's workers"
    )]
    no_worker: bool,

    #[arg(
        last = true,
        value_name = "DAEMON_FLAGS",
        help = "More flags for capsid daemon, such as --runsc PATH or --docker-socket PATH, after --"
    )]
    args: Vec<String>,
}

#[derive(Args)]
pub(crate) struct UninstallArgs {
    #[arg(
        long,
        requires = "yes",
        help = "Also stop every sandbox, and remove the state, the seal file, and the releases"
    )]
    purge: bool,

    #[arg(long, help = "Confirm --purge, which can't be undone")]
    yes: bool,
}

#[derive(Serialize)]
struct Installed<'a> {
    version: &'a str,
    role: Role,
    unit: &'a str,
    packages: Vec<&'static str>,
    restarted: bool,
}

#[derive(Serialize)]
struct Received<'a> {
    version: &'a str,
}

#[derive(Serialize)]
struct Uninstalled {
    units: Vec<&'static str>,
    purged: bool,
}

// What `capsid doctor` reports, as far as install reads it.
#[derive(Deserialize)]
struct DoctorReport {
    checks: Vec<DoctorCheck>,
}

#[derive(Deserialize)]
struct DoctorCheck {
    name: String,
    status: String,
    detail: String,
}

pub(crate) async fn install(args: InstallArgs, output: Output) -> Result<ExitCode> {
    if args.receive {
        packages::require_root()?;
        let release = release::receive(io::stdin().lock(), Path::new(RELEASES))?;
        output.show(
            &Received {
                version: &release.version,
            },
            |out| writeln!(out, "received Capsid {}", release.version),
        )?;
        return Ok(ExitCode::SUCCESS);
    }

    let setup = Setup {
        role: if args.join.is_some() {
            Role::Worker
        } else {
            Role::Controller
        },
        worker: !args.no_worker,
        api_listen: args.api_listen,
        ssh_listen: args.ssh_listen,
        ingress: args.ingress_endpoint,
        edge: args.edge.map(|listen| Edge {
            listen,
            acme: args.edge_acme,
        }),
        labels: args.labels.into_iter().collect(),
        taints: args.taints.into_iter().collect(),
        args: args.args,
    };
    setup.validate()?;
    packages::check_host()?;
    let source = release::own()?;
    let release = release::open(&source)?;
    if let Some(current) = release::current()?
        && current != release.version
    {
        return Err(Error::conflict(format!(
            "Capsid {current} is installed on this host; remove it with capsid uninstall --purge --yes before installing {}",
            release.version
        )));
    }

    let previous = HostRecord::load()?;
    if let Some(record) = &previous
        && record.setup.role != setup.role
    {
        return Err(Error::conflict(format!(
            "this host runs {}; remove it with capsid uninstall before it runs {}",
            record.setup.role.unit(),
            setup.role.unit()
        )));
    }

    output.progress("checking the host's packages");
    let packages = packages::install_missing()?;
    packages::forward_ipv4()?;
    release::place(&source, &release, Path::new(RELEASES))?;
    release::make_current(&release.version)?;
    private_directory(Path::new(ETC))?;
    if setup.role == Role::Controller && !Path::new(SEAL_FILE).exists() {
        SealingKey::generate(Path::new(SEAL_FILE))?;
    }

    output.progress("running capsid doctor");
    doctor().await?;
    if let Some(enrollment) = &args.join {
        join(enrollment, output).await?;
    }

    let unit = setup.role.unit();
    let record = HostRecord::create(&release.version, &setup);
    write_unit(unit, &setup.unit())?;
    systemctl(false, &["daemon-reload"]).await?;
    systemctl(false, &["enable", "--quiet", "--", unit]).await?;

    // The record is stored last, so a run that stopped before the restart
    // leaves the old one, and the next run still restarts the daemon.
    let restarted = previous.as_ref() != Some(&record) && active(unit).await?;
    if restarted {
        systemctl(false, &["restart", "--", unit]).await?;
    }

    output.progress(format_args!("starting {unit}"));
    let socket = (setup.role == Role::Controller).then(|| PathBuf::from(DEFAULT_SOCKET));
    service::start(false, unit, socket.as_deref()).await?;
    record.store()?;
    let installed = Installed {
        version: &release.version,
        role: setup.role,
        unit,
        packages,
        restarted,
    };
    output.show(&installed, |out| {
        writeln!(out, "Capsid {} runs as {unit}", release.version)
    })?;
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn uninstall(args: UninstallArgs, output: Output) -> Result<ExitCode> {
    packages::require_root()?;
    let mut units = Vec::new();
    for unit in [CONTROLLER_UNIT, WORKER_UNIT] {
        let path = Path::new(UNITS).join(unit);
        if !path.exists() {
            continue;
        }

        output.progress(format_args!("stopping {unit}"));
        systemctl(false, &["disable", "--now", "--quiet", "--", unit]).await?;
        fs::remove_file(&path)?;
        units.push(unit);
    }

    systemctl(false, &["daemon-reload"]).await?;
    fs::remove_file(HOST_RECORD).ignore_not_found()?;

    if args.purge {
        output.progress("stopping every sandbox");
        systemctl(false, &["stop", "--", ATTEMPT_UNITS, PUBLISHER_UNITS]).await?;
        purge()?;
    }

    let uninstalled = Uninstalled {
        units,
        purged: args.purge,
    };
    output.show(&uninstalled, |out| {
        if uninstalled.purged {
            writeln!(out, "removed Capsid and its state from this host")
        } else {
            writeln!(
                out,
                "stopped Capsid; its state, seal file, and releases stay until capsid uninstall --purge --yes"
            )
        }
    })?;
    Ok(ExitCode::SUCCESS)
}

// Removes what Capsid keeps on the host, once nothing of it runs. A mount
// left under a state directory would take the files of another filesystem
// with it, so one stops the purge.
fn purge() -> Result<()> {
    let states = [CONTROLLER_STATE, WORKER_STATE];
    let mounts = fs::read_to_string("/proc/self/mountinfo")?;
    if let Some(mount) = mounts_under(&mounts, &states).first() {
        return Err(Error::precondition_failed(format!(
            "{mount} is still mounted; unmount it, then run capsid uninstall --purge --yes again"
        )));
    }

    for directory in states.into_iter().chain([ETC, OPT]) {
        fs::remove_dir_all(directory).ignore_not_found()?;
    }

    for file in [COMMAND_LINK, FORWARDING] {
        fs::remove_file(file).ignore_not_found()?;
    }
    Ok(())
}

// The mount points in `/proc/self/mountinfo` at or below any of `roots`.
fn mounts_under(mountinfo: &str, roots: &[&str]) -> Vec<String> {
    mountinfo
        .lines()
        .filter_map(|line| line.split(' ').nth(4))
        .filter(|point| {
            roots.iter().any(|root| {
                point
                    .strip_prefix(root)
                    .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
            })
        })
        .map(str::to_owned)
        .collect()
}

fn private_directory(path: &Path) -> Result<()> {
    DirBuilder::new()
        .recursive(true)
        .mode(PRIVATE_DIRECTORY)
        .create(path)?;
    Ok(())
}

// Joins the cluster as a worker, unless the worker's state shows it did.
// The state directory of a join must be empty, so a second run that finds
// one keeps it and leaves the enrollment file unused.
async fn join(enrollment: &Path, output: Output) -> Result<()> {
    let state = Path::new(WORKER_STATE);
    if fs::read_dir(state)
        .ignore_not_found()?
        .is_some_and(|mut entries| entries.next().is_some())
    {
        return Ok(());
    }

    output.progress("joining the cluster");
    let member =
        capsid_membership::join(&StateRoot::new(state), enrollment, None, MemberRole::Worker)
            .await?;
    output.progress(format_args!("joined as worker {}", member.node));
    Ok(())
}

fn write_unit(unit: &str, contents: &str) -> Result<()> {
    let directory = openat(
        CWD,
        UNITS,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )?;
    atomic_write_at(&directory, unit, UNIT_MODE, |file| {
        file.write_all(contents.as_bytes())
    })?;
    Ok(())
}

async fn active(unit: &str) -> Result<bool> {
    let state = systemctl(
        false,
        &["show", "--property=ActiveState", "--value", "--", unit],
    )
    .await?;
    Ok(String::from_utf8_lossy(&state.stdout).trim() == "active")
}

// Runs the installed release's `capsid doctor` with the unit's `PATH`, so it
// checks the Firecracker and guest assets the daemon will use.
async fn doctor() -> Result<()> {
    let finished = Command::new(CURRENT_CAPSID)
        .args(["--json", "doctor", "--storage-path", STORAGE])
        .args(["--guest-assets", CURRENT_GUEST_ASSETS])
        .env("PATH", format!("{CURRENT_BIN}:{SYSTEM_PATH}"))
        .stdin(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .output()
        .await?;
    if finished.status.success() {
        return Ok(());
    }

    let report: DoctorReport = serde_json::from_slice(&finished.stdout).map_err(|error| {
        Error::internal(format!("capsid doctor exited with {}", finished.status)).with_source(error)
    })?;
    let failed: Vec<String> = report
        .checks
        .iter()
        .filter(|check| check.status == "failed")
        .map(|check| format!("{}: {}", check.name, check.detail))
        .collect();
    Err(Error::precondition_failed(format!(
        "capsid doctor found problems on this host; {}",
        failed.join("; ")
    )))
}

#[cfg(test)]
mod tests;
