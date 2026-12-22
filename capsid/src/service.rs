use std::{
    io::{self, Write},
    num::NonZeroU32,
    path::{Path, PathBuf},
    process::{self, ExitCode, Stdio},
    str,
    time::Duration,
};

use capsid_client::{Client, DEFAULT_SOCKET};
use capsid_core::find;
use capsid_error::{Error, Result};
use capsid_model::api::{self, Health, route};
use clap::Args;
use serde::Serialize;
use tokio::{process::Command, time::timeout};

use crate::{output::Output, wait};

const READY_TIMEOUT: Duration = Duration::from_secs(15);

const PROBE_TIMEOUT: Duration = Duration::from_secs(2);

const SYSTEMCTL_TIMEOUT: Duration = Duration::from_secs(10);

const MAX_UNIT_LEN: usize = 109;

#[derive(Serialize)]
struct Ready<'a> {
    socket: &'a Path,
    manager: &'a str,
    unit: &'a str,
}

#[derive(Args)]
pub(crate) struct UpArgs {
    #[arg(long, help = "The user's service manager instead of the system's")]
    user: bool,

    #[arg(long)]
    unit: Option<String>,
}

pub(crate) async fn up(args: UpArgs, socket: Option<&Path>, output: Output) -> Result<ExitCode> {
    let UpArgs { user, unit } = args;
    let unit = unit.unwrap_or_else(|| "capsid.service".to_owned());
    validate_unit(&unit)?;
    let socket: PathBuf = socket.map_or_else(|| DEFAULT_SOCKET.into(), Path::to_owned);
    start(user, &unit, Some(&socket)).await?;
    let ready = Ready {
        socket: &socket,
        manager: manager(user),
        unit: &unit,
    };
    output.show(&ready, |out| {
        writeln!(
            out,
            "Capsid is ready at unix://{} ({} service {unit})",
            socket.display(),
            manager(user)
        )
    })?;
    Ok(ExitCode::SUCCESS)
}

fn manager(user: bool) -> &'static str {
    if user { "user" } else { "system" }
}

// Starts a unit that is installed, unless it is ready already, and waits
// until it is: active and answering on `socket`, or only active for a unit
// with no socket, such as a worker's.
pub(crate) async fn start(user: bool, unit: &str, socket: Option<&Path>) -> Result<()> {
    let manager = manager(user);
    let journal = format!(
        "journalctl {}-u {unit} -n 50 --no-pager",
        if user { "--user " } else { "" }
    );
    let show = systemctl(
        user,
        &["show", "--property=LoadState", "--value", "--", unit],
    )
    .await?;
    if String::from_utf8_lossy(&show.stdout).trim() != "loaded" {
        return Err(Error::not_found(format!(
            "{manager} service {unit} is not installed; write a unit that runs capsid daemon, or pass --user, --unit NAME.service, and --socket /absolute/api.sock for an existing one"
        )));
    }

    if !readiness(user, unit, socket).await? {
        for action in ["reset-failed", "start"] {
            systemctl(user, &[action, "--", unit])
                .await
                .map_err(|error| {
                    Error::failure(error.category(), format!("inspect {journal}"))
                        .with_source(error)
                })?;
        }
    }

    wait::until(
        READY_TIMEOUT,
        async || Ok(readiness(user, unit, socket).await?.then_some(())),
        || format!("{manager} service {unit} did not become ready; inspect {journal}"),
    )
    .await
}

async fn readiness(user: bool, unit: &str, socket: Option<&Path>) -> Result<bool> {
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
        let text = str::from_utf8(&state.stdout)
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
        let Some(socket) = socket else {
            return Ok(true);
        };
        let client = Client::for_local_process(socket.to_owned(), pid);
        let health: Health = match client.get(route::HEALTH).await {
            Ok(health) => health,
            // The client wraps a failed connection in a failure that names
            // the socket, with the I/O error as its source.
            Err(error) if find::<io::Error>(&error).is_some_and(not_listening) => return Ok(false),
            Err(error) => {
                let error = Error::from(error);
                return Err(Error::failure(
                    error.category(),
                    format!("health probe of the Capsid service at {}", socket.display()),
                )
                .with_source(error));
            }
        };
        if health.api_version != api::VERSION {
            return Err(Error::unsupported(format!(
                "unsupported Capsid API version {} at {}; expected version {}",
                health.api_version,
                socket.display(),
                api::VERSION
            )));
        }
        Ok(true)
    };
    match timeout(PROBE_TIMEOUT, probe).await {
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

pub(crate) async fn systemctl(user: bool, arguments: &[&str]) -> Result<process::Output> {
    let mut command = Command::new("systemctl");
    command
        .args(user.then_some("--user"))
        .args(arguments)
        .kill_on_drop(true)
        .stdin(Stdio::null());
    let finished = timeout(SYSTEMCTL_TIMEOUT, command.output())
        .await
        .map_err(|_| Error::timed_out("systemctl timed out; check the selected systemd manager"))?
        .map_err(|error| {
            let error = Error::from(error);
            Error::failure(
                error.category(),
                "cannot run systemctl; install systemd and start the selected service manager",
            )
            .with_source(error)
        })?;
    if !finished.status.success() {
        return Err(Error::internal(format!(
            "systemctl {} failed: {}; ensure the {} service manager is available",
            arguments.first().copied().unwrap_or(""),
            String::from_utf8_lossy(&finished.stderr).trim(),
            if user { "user" } else { "system" }
        )));
    }
    Ok(finished)
}
