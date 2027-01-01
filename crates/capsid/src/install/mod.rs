pub(crate) mod layout;
pub(crate) mod packages;
pub(crate) mod record;
pub(crate) mod release;
pub(crate) mod request;
pub(crate) mod unit;

use std::{
    fs::{self, DirBuilder},
    io::{self, Write as _},
    net::SocketAddr,
    os::unix::fs::DirBuilderExt as _,
    path::{Path, PathBuf},
    process::{ExitCode, Stdio},
    time::Duration,
};

use capsid_client::DEFAULT_SOCKET;
use capsid_cluster::agent;
use capsid_core::{ErrorReport as _, IgnoreNotFound as _, diagnostic, files::atomic_write_at};
use capsid_daemon::doctor::{CheckStatus, DoctorReport, STORAGE_CHECK};
use capsid_error::{Error, Result};
use capsid_host::{HOST_RECORD, StateRoot};
use capsid_identity::private_read;
use capsid_model::{NodeId, cluster::Role, cluster_file::HostRole};
use clap::Args;
use rustix::fs::{CWD, Mode, OFlags, openat};
use serde::{Deserialize, Serialize};
use tokio::process::Command;

use crate::{
    cli::ConfirmArgs,
    install::{
        layout::{
            COMMAND_LINK, CONTROLLER_STATE, CONTROLLER_UNIT, CURRENT_BIN, CURRENT_CAPSID,
            CURRENT_GUEST_ASSETS, ETC, OPT, RELEASES, STORAGE, SYSCTL, SYSTEM_PATH, UNITS,
            WORKER_STATE, WORKER_UNIT,
        },
        record::HostRecord,
        request::{Join, Request},
        unit::{Edge, Setup, unit_name},
    },
    output::Output,
    service::{self, systemctl},
    wait,
};

const UNIT_MODE: u32 = 0o644;

const REACH_CONTROLLER_TIMEOUT: Duration = Duration::from_secs(45);

const WORKER_LOG_LINES: &str = "10";

const PRIVATE_DIRECTORY: u32 = 0o700;

// The attempts' transient units, which outlive the daemon.
const ATTEMPT_UNITS: &str = "capsid-vm-*.service";

const PUBLISHER_UNITS: &str = "capsid-publisher-*.service";

// What empties the host before it goes down, which nothing does without a
// daemon.
const SHUTDOWN_UNITS: &str = "capsid-shutdown-*.service";

const EVERY_UNIT: &str = "capsid*.service";

// The arguments that say what the host runs.
const SETUP_FLAGS: [&str; 8] = [
    "join",
    "ingress_endpoint",
    "api_listen",
    "ssh_listen",
    "edge",
    "no_worker",
    "no_seal_file",
    "args",
];

#[derive(Args)]
pub(crate) struct InstallArgs {
    #[arg(
        long,
        conflicts_with_all = SETUP_FLAGS,
        conflicts_with = "upgrade",
        help = "Only receive a release: read its archive from standard input, check it, and keep it under /opt/capsid/releases"
    )]
    receive: bool,

    #[arg(
        long,
        hide = true,
        conflicts_with_all = SETUP_FLAGS,
        conflicts_with_all = ["receive", "upgrade"],
        help = "Read what to install from standard input, as `capsid cluster up` sends it"
    )]
    request: bool,

    #[arg(
        long,
        conflicts_with_all = SETUP_FLAGS,
        help = "Replace the release on this host with this one, and keep the daemon's flags; both must have the same formats"
    )]
    upgrade: bool,

    #[arg(
        long,
        value_name = "FILE",
        help = "Join a cluster with an enrollment file from `capsid cluster token`, as the worker or the controller the file is for"
    )]
    join: Option<PathBuf>,

    #[arg(
        long,
        requires = "join",
        help = "Move aside the files of the controller that is here, for one that the cluster lost or removed; the sandboxes and volumes of its worker stay"
    )]
    replace: bool,

    #[arg(
        long,
        requires = "join",
        help = "Where the cluster's other hosts reach a joining controller, such as 10.0.0.12:7000"
    )]
    endpoint: Option<SocketAddr>,

    #[arg(
        long,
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
        conflicts_with = "edge",
        help = "Run only a controller; instances go to the cluster's workers"
    )]
    no_worker: bool,

    #[arg(
        long,
        help = "Run the controller without a seal file, for a keyring that only key shares open"
    )]
    no_seal_file: bool,

    #[arg(
        last = true,
        value_name = "DAEMON_FLAGS",
        help = "More flags for `capsid daemon`, such as --runsc PATH or --docker-socket PATH, after --"
    )]
    args: Vec<String>,
}

impl InstallArgs {
    fn request(self) -> Result<Request> {
        let installed = HostRecord::load()?;
        if self.upgrade {
            let record =
                installed.ok_or_else(|| Error::not_found("no Capsid is installed on this host"))?;
            return Ok(Request::upgrade(record.setup));
        }

        let join = match &self.join {
            Some(file) => Some(Join {
                grant: private_read(file)?,
                endpoint: self.endpoint,
                replaces: self.replace,
            }),
            None => None,
        };
        let role = match join.as_ref().map(|join| join.grant.role) {
            // A host that joined before keeps its role when its flags change.
            None => installed.map_or(HostRole::Controller, |record| record.setup.role),
            Some(Role::Controller) => HostRole::Controller,
            Some(Role::Worker) if self.replace => {
                return Err(Error::invalid(
                    "--replace is for a controller; a worker doesn't have to join again",
                ));
            }
            Some(Role::Worker) => HostRole::Worker,
            Some(Role::Proxy) => {
                return Err(Error::invalid(
                    "the enrollment file is for a proxy, which `capsid proxy join` takes",
                ));
            }
        };
        let setup = Setup {
            role,
            worker: !self.no_worker,
            seal_file: !self.no_seal_file,
            api_listen: self.api_listen,
            ssh_listen: self.ssh_listen,
            ingress: self.ingress_endpoint,
            edge: self.edge.map(|listen| Edge {
                listen,
                acme: self.edge_acme,
            }),
            args: self.args,
        };
        Ok(Request {
            join,
            ..Request::new(setup)
        })
    }
}

#[derive(Args)]
pub(crate) struct UninstallArgs {
    #[arg(
        long,
        help = "Also stop every sandbox, and remove the state, the seal file, and the releases"
    )]
    purge: bool,

    #[command(flatten)]
    confirm: ConfirmArgs,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Installed {
    version: String,

    role: HostRole,

    unit: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) node: Option<NodeId>,

    packages: Vec<String>,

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

pub(crate) async fn install(args: InstallArgs, output: Output) -> Result<ExitCode> {
    packages::require_root()?;
    if args.receive {
        let release = release::receive(io::stdin().lock(), Path::new(RELEASES))?;
        output.line(
            &Received {
                version: &release.version,
            },
            format_args!("received Capsid {}", release.version),
        )?;
        return Ok(ExitCode::SUCCESS);
    }

    let request = if args.request {
        Request::read(io::stdin().lock())?
    } else {
        args.request()?
    };
    let installed = apply(request, output).await?;
    output.line(
        &installed,
        format_args!("Capsid {} runs as {}", installed.version, installed.unit),
    )?;
    Ok(ExitCode::SUCCESS)
}

async fn apply(request: Request, output: Output) -> Result<Installed> {
    let setup = &request.setup;
    let role = setup.role;
    setup.validate()?;
    let worker = setup.worker;
    packages::check_host(worker)?;
    let source = release::own()?;
    let release = release::open(&source)?;
    let current = release::current()?;
    if let Some(current) = &current
        && *current != release.version
    {
        if !request.upgrade {
            return Err(Error::conflict(format!(
                "Capsid {current} is installed on this host; `capsid install --upgrade` replaces it with {}",
                release.version
            )));
        }

        release::check_upgrade(&release)?;
    }

    let previous = HostRecord::load()?;
    if let Some(record) = &previous
        && record.setup.role != role
    {
        return Err(Error::conflict(format!(
            "this host runs {}; remove it with `capsid uninstall` before it runs {}",
            unit_name(record.setup.role),
            unit_name(role)
        )));
    }

    output.progress("checking the host's packages");
    let packages = packages::install_missing()?;
    packages::set_sysctls()?;
    release::place(&source, &release, Path::new(RELEASES))?;
    release::make_current(&release.version)?;
    private_directory(Path::new(ETC))?;
    request::seal(&request)?;

    if worker && !packages::has_kvm() {
        output.progress("warning: the host has no KVM, so it runs sandboxes only in gVisor");
    }

    output.progress("running capsid doctor");
    doctor(worker, previous.is_some(), output).await?;
    if let Some(join) = request.join {
        output.progress("joining the cluster");
        join_cluster(role, setup.api_listen, join).await?;
    }

    let name = unit_name(role);
    let unit = setup.unit();
    let node = match role {
        HostRole::Controller => None,
        HostRole::Worker => Some(request::worker_node()?),
    };
    let record = HostRecord::create(&release.version, setup, node);

    // The record is stored once the daemon runs, so a run that stopped before
    // the restart leaves the old one, and the next run still restarts it.
    let written = fs::read_to_string(Path::new(UNITS).join(name)).ignore_not_found()?;
    let unchanged = previous.as_ref() == Some(&record) && written.as_ref() == Some(&unit);
    write_unit(name, &unit)?;
    systemctl(false, &["daemon-reload"]).await?;
    systemctl(false, &["enable", "--quiet", "--", name]).await?;
    let restarted = !unchanged && active(name).await?;
    if restarted {
        systemctl(false, &["restart", "--", name]).await?;
    }

    output.progress(format_args!("starting {name}"));
    let socket = (role == HostRole::Controller).then(|| Path::new(DEFAULT_SOCKET));
    service::start(false, name, socket).await?;
    record.store()?;
    if role == HostRole::Worker {
        output.progress("waiting for a controller");
        reach_controller(name).await?;
    }

    // The release before this one stays, to go back to.
    let kept = [Some(release.version.clone()), current];
    release::sweep(Path::new(RELEASES), kept.iter().flatten())?;
    Ok(Installed {
        version: release.version,
        role,
        unit: name.to_owned(),
        node,
        packages: packages.into_iter().map(str::to_owned).collect(),
        restarted,
    })
}

async fn join_cluster(role: HostRole, api_listen: Option<SocketAddr>, join: Join) -> Result<()> {
    // The files of a controller move aside only while no daemon has them.
    let stops = join.replaces_controller(role) && active(unit_name(role)).await?;
    if stops {
        systemctl(false, &["stop", "--", unit_name(role)]).await?;
    }

    let joined = request::join(role, api_listen, join).await;
    if stops
        && joined.is_err()
        && let Err(error) = systemctl(false, &["start", "--", unit_name(role)]).await
    {
        diagnostic::warning!("starting the daemon again: {}", error.report());
    }
    joined
}

pub(crate) async fn uninstall(args: UninstallArgs, output: Output) -> Result<ExitCode> {
    if args.purge {
        args.confirm
            .require("every sandbox and volume on this host, and its keys")?;
    }

    packages::require_root()?;
    let mut units = Vec::new();
    for unit in [CONTROLLER_UNIT, WORKER_UNIT] {
        let path = Path::new(UNITS).join(unit);
        if !path.try_exists()? {
            continue;
        }

        output.progress(format_args!("stopping {unit}"));
        systemctl(false, &["disable", "--now", "--quiet", "--", unit]).await?;
        fs::remove_file(&path)?;
        units.push(unit);
    }

    systemctl(false, &["stop", "--", SHUTDOWN_UNITS]).await?;
    systemctl(false, &["daemon-reload"]).await?;
    // A controller that was taken out of its cluster ended in failure, which
    // systemd would keep listing.
    systemctl(false, &["reset-failed", "--", EVERY_UNIT]).await?;
    fs::remove_file(HOST_RECORD).ignore_not_found()?;

    if args.purge {
        output.progress("stopping every sandbox");
        // Their files go anyway, so nothing gets time to end. Systemd fails to
        // kill a unit whose processes end meanwhile; the stop ends what is left.
        let units = [ATTEMPT_UNITS, PUBLISHER_UNITS];
        let _ = systemctl(
            false,
            &[&["kill", "--signal=KILL", "--"], &units[..]].concat(),
        )
        .await;
        systemctl(false, &[&["stop", "--"], &units[..]].concat()).await?;
        purge()?;
    }

    let uninstalled = Uninstalled {
        units,
        purged: args.purge,
    };
    output.line(
        &uninstalled,
        if uninstalled.purged {
            "removed Capsid and its state from this host"
        } else {
            "stopped Capsid; its state, seal file, and releases stay until capsid uninstall --purge --yes"
        },
    )?;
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
            "{mount} is still mounted; unmount it, then run `capsid uninstall --purge --yes` again"
        )));
    }

    for directory in states.into_iter().chain([ETC, OPT]) {
        fs::remove_dir_all(directory).ignore_not_found()?;
    }

    for file in [COMMAND_LINK, SYSCTL] {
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

// Waits until the worker that runs now has a controller, since systemd calls a
// unit active whose daemon then stops, or looks for a controller in vain.
async fn reach_controller(unit: &str) -> Result<()> {
    let root = StateRoot::new(WORKER_STATE);
    let connected = wait::poll(REACH_CONTROLLER_TIMEOUT, async || {
        let status = agent::status(&root).ignore_not_found()?;
        Ok(status
            .is_some_and(|status| status.is_connected())
            .then_some(()))
    })
    .await?;
    if connected.is_some() {
        return Ok(());
    }

    let log = Command::new("journalctl")
        .args([
            "-u",
            unit,
            "-n",
            WORKER_LOG_LINES,
            "--no-pager",
            "-o",
            "cat",
        ])
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output()
        .await?;
    Err(Error::timed_out(format!(
        "the worker runs and has reached no controller; the end of its log:\n{}",
        String::from_utf8_lossy(&log.stdout).trim_end()
    )))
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
// checks the Firecracker and guest assets the daemon will use. A host that
// runs already may be full, which keeps no change of its service from being
// made.
async fn doctor(worker: bool, installed: bool, output: Output) -> Result<()> {
    let finished = Command::new(CURRENT_CAPSID)
        .args(["--json", "doctor", "--storage-path", STORAGE])
        .args(["--guest-assets", CURRENT_GUEST_ASSETS])
        .args((!worker).then_some("--no-worker"))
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
    let mut failed = Vec::new();
    for check in report.checks {
        if check.status == CheckStatus::Passed {
            continue;
        }

        if installed && check.name == STORAGE_CHECK {
            output.progress(format_args!("warning: {}", check.detail));
        } else {
            failed.push(format!("{}: {}", check.name, check.detail));
        }
    }

    if failed.is_empty() {
        return Ok(());
    }

    Err(Error::precondition_failed(format!(
        "capsid doctor found problems on this host; {}",
        failed.join("; ")
    )))
}

#[cfg(test)]
mod tests;
