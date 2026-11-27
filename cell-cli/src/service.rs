use std::{
    io::{self, Write},
    num::NonZeroU32,
    path::{Path, PathBuf},
    process::{ExitCode, Output, Stdio},
    time::Duration,
};

use cell::{
    api::Health,
    client::Client,
    error::{Error, Result},
    preparation,
    versions,
};
use cell_protocol::ErrorReport;
use clap::Args;
use serde::Deserialize;
use cell_model::api::route;
use cell_model::RuntimeMode;

use crate::{
    context,
    installation::{self, Installation},
    output, wait,
};

const READY_TIMEOUT: Duration = Duration::from_secs(15);

const PROBE_TIMEOUT: Duration = Duration::from_secs(2);

const SYSTEMCTL_TIMEOUT: Duration = Duration::from_secs(10);

const PREFLIGHT_TIMEOUT: Duration = Duration::from_secs(30);

const MAX_UNIT_LEN: usize = 109;

#[derive(Args)]
pub(crate) struct UpArgs {
    #[arg(long, conflicts_with = "system")]
    user: bool,

    #[arg(long, conflicts_with = "user")]
    system: bool,

    #[arg(long)]
    unit: Option<String>,
}

const INSTALL_HELP: &str = "Install a verified Cell archive first: python3 cell-node/libexec/install.py --archive cell-linux-amd64.tar.gz --sha256 SHA256 --user --diagnostic-unjailed. Then use the installed ~/.local/lib/cell/bin/cell. For an existing custom service, pass --user or --system, --unit NAME.service, and --socket /absolute/api.sock.";

pub(crate) async fn up(args: UpArgs, socket: Option<&Path>) -> Result<ExitCode> {
    let UpArgs { user, system, unit } = args;
    let installed = installation::current()?;
    if installed.is_none() && !user && !system && unit.is_none() {
        return Err(Error::invalid(INSTALL_HELP));
    }

    let saved = installed.as_ref().map(|i| &i.service);
    let user = user || (!system && saved.is_some_and(|service| service.user));
    let unit = unit.unwrap_or_else(|| saved.map_or("cell.service", |s| &s.unit).to_owned());
    validate_unit(&unit)?;
    let matches_installation = saved.is_some_and(|s| s.user == user && s.unit == unit);
    if socket.is_none() && saved.is_some() && !matches_installation {
        return Err(Error::invalid(
            "the service override differs from this installation; pass --socket /absolute/api.sock for that service",
        ));
    }

    let socket: PathBuf = socket.map_or_else(
        || saved.map_or_else(|| context::DEFAULT_SOCKET.into(), |s| s.socket.clone()),
        Path::to_owned,
    );
    let manager = if user { "user" } else { "system" };
    let journal = format!(
        "journalctl {}-u {unit} -n 50 --no-pager",
        if user { "--user " } else { "" }
    );
    let show = systemctl(
        user,
        &["show", "--property=LoadState", "--value", "--", &unit],
    )
    .await?;
    if String::from_utf8_lossy(&show.stdout).trim() != "loaded" {
        return Err(Error::not_found(format!(
            "{manager} service {unit} is not installed. {INSTALL_HELP}"
        )));
    }

    let expected_mode = saved
        .filter(|_| matches_installation)
        .map(|s| RuntimeMode::selected(s.diagnostic_unjailed));
    let healthy = readiness(user, &unit, &socket, expected_mode).await?;
    if !healthy {
        if matches_installation
            && saved.is_some_and(|s| socket == s.socket)
            && let Some(installed) = &installed
        {
            preflight(installed).await?;
        }
        for action in ["reset-failed", "start"] {
            systemctl(user, &[action, "--", &unit])
                .await
                .map_err(|error| error.context(format!("inspect {journal}")))?;
        }
    }

    wait::until(
        READY_TIMEOUT,
        async || {
            Ok(readiness(user, &unit, &socket, expected_mode)
                .await?
                .then_some(()))
        },
        || {
            format!(
                "{manager} service {unit} did not become ready at {}; inspect {journal}",
                socket.display()
            )
        },
    )
    .await?;
    writeln!(
        output::stdout(),
        "Cell is ready at unix://{} ({manager} service {unit})",
        socket.display()
    )?;
    Ok(ExitCode::SUCCESS)
}

async fn readiness(
    user: bool,
    unit: &str,
    socket: &Path,
    expected_mode: Option<RuntimeMode>,
) -> Result<bool> {
    let probe = async {
        let state = systemctl(
            user,
            &[
                "show",
                "--property=ActiveState",
                "--property=MainPID",
                "--",
                unit,
            ],
        )
        .await?;
        let text = std::str::from_utf8(&state.stdout)
            .map_err(|error| Error::internal("systemctl output is not UTF-8").with_source(error))?;
        let mut active = None;
        let mut pid = None;
        for line in text.lines() {
            if let Some(value) = line.strip_prefix("ActiveState=") {
                if active.replace(value == "active").is_some() {
                    return Err(Error::internal("systemctl returned duplicate ActiveState"));
                }
            } else if let Some(value) = line.strip_prefix("MainPID=") {
                let value: u32 = value
                    .parse()
                    .map_err(|_| Error::internal("systemctl returned an invalid MainPID"))?;
                if pid.replace(value).is_some() {
                    return Err(Error::internal("systemctl returned duplicate MainPID"));
                }
            }
        }

        let active =
            active.ok_or_else(|| Error::internal("systemctl did not return ActiveState"))?;
        let pid = pid.ok_or_else(|| Error::internal("systemctl did not return MainPID"))?;
        let Some(pid) = NonZeroU32::new(pid).filter(|_| active) else {
            return Ok(false);
        };
        let client = Client::for_local_process(socket.to_owned(), pid);
        let health: Health = match client.get(route::HEALTH).await {
            Ok(health) => health,
            Err(Error::Io(error)) if not_listening(&error) => return Ok(false),
            Err(error) => {
                return Err(error.context(format!(
                    "health probe of the Cell service at {}",
                    socket.display()
                )));
            }
        };
        if health.api_version != versions::API {
            return Err(Error::unsupported(format!(
                "unsupported Cell API version {} at {}; expected version {}",
                health.api_version,
                socket.display(),
                versions::API
            )));
        }

        if expected_mode.is_some_and(|mode| mode != health.mode) {
            return Err(Error::conflict(format!(
                "service {unit} reports an execution mode different from its installation receipt; check the unit and socket"
            )));
        }
        Ok(true)
    };
    match tokio::time::timeout(PROBE_TIMEOUT, probe).await {
        Ok(result) => result,
        Err(_) => Ok(false),
    }
}

// The service is starting or restarting, not broken.
fn not_listening(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::NotFound
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::TimedOut
            | io::ErrorKind::UnexpectedEof
    )
}

fn validate_unit(unit: &str) -> Result<()> {
    if unit.len() > MAX_UNIT_LEN
        || !unit.ends_with(".service")
        || !unit
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        || !unit
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
    {
        return Err(Error::invalid(
            "service name requires letters, digits, '.', '_', or '-', followed by .service",
        ));
    }
    Ok(())
}

async fn systemctl(user: bool, arguments: &[&str]) -> Result<Output> {
    let mut command = tokio::process::Command::new("systemctl");
    command
        .args(user.then_some("--user"))
        .args(arguments)
        .kill_on_drop(true)
        .stdin(Stdio::null());
    let output = tokio::time::timeout(SYSTEMCTL_TIMEOUT, command.output())
        .await
        .map_err(|_| Error::timed_out("systemctl timed out; check the selected systemd manager"))?
        .map_err(|error| {
            io::Error::new(
                error.kind(),
                format!(
                    "cannot run systemctl: {}; install systemd and start the selected service manager", error.report()
                ),
            )
        })?;
    if !output.status.success() {
        return Err(Error::internal(format!(
            "systemctl {} failed: {}; ensure the {} service manager is available",
            arguments.first().copied().unwrap_or(""),
            String::from_utf8_lossy(&output.stderr).trim(),
            if user { "user" } else { "system" }
        )));
    }
    Ok(output)
}

#[derive(Deserialize)]
struct Prerequisites {
    checks: Vec<Prerequisite>,
}

#[derive(Deserialize)]
struct Prerequisite {
    name: String,
    status: String,
    detail: String,
    remedy: Option<String>,
}

async fn preflight(installed: &Installation) -> Result<()> {
    let mut command = tokio::process::Command::new(installed.prefix.join("bin/cell-node"));
    command
        .args(["doctor", "--json", "--storage-path"])
        .arg(&installed.service.state_dir)
        .kill_on_drop(true)
        .stdin(Stdio::null());
    let output = tokio::time::timeout(PREFLIGHT_TIMEOUT, command.output())
        .await
        .map_err(|_| {
            Error::timed_out(
                "host prerequisite checks timed out; run cell doctor --json for details",
            )
        })??;
    let report: Prerequisites = serde_json::from_slice(&output.stdout).map_err(|error| {
        Error::internal(format!(
            "cannot read installed host checks: {error}; {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    })?;
    let required = if installed.service.diagnostic_unjailed {
        &[
            "platform",
            "kvm",
            "firecracker",
            "jailer",
            "mkfs.ext4",
            "storage",
        ][..]
    } else {
        &[
            "platform",
            "kvm",
            "systemd",
            "cgroup_v2",
            "jailer_permissions",
            "firecracker",
            "jailer",
            "systemd-run",
            "mkfs.ext4",
            "storage",
        ][..]
    };
    let mut failures = Vec::new();
    for name in required {
        match report.checks.iter().find(|c| c.name == *name) {
            Some(check) if check.status == "passed" => {}
            Some(check) => failures.push(format!(
                "{}: {}. {}",
                check.name,
                check.detail,
                check
                    .remedy
                    .as_deref()
                    .unwrap_or("Run cell doctor --json for details.")
            )),
            None => failures.push(format!(
                "missing host check {name}; reinstall a compatible Cell bundle"
            )),
        }
    }

    if !failures.is_empty() {
        return Err(Error::internal(format!(
            "host prerequisites failed:\n{}",
            failures.join("\n")
        )));
    }

    let assets = installed.guest_assets();
    preparation::validate_guest_assets(&assets).map_err(|error| {
        error.context(format!(
            "guest assets at {} are invalid; reinstall a compatible verified Cell archive",
            assets.display()
        ))
    })?;
    Ok(())
}
