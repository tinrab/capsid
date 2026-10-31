//! CLI operations for local service.

use super::{Commands, context, firecracker_paths, installation, output};
use cell::{
    api, client::Client, preparation, runtime::Docker, supervisor::RuntimeMode, worker::DriverPaths,
};
use std::{
    env,
    fs::File,
    io::{self, Write},
    num::NonZeroU32,
    path::{Path, PathBuf},
    process::{ExitCode, Output, Stdio},
    time::Duration,
};

pub(super) async fn run(command: Commands, socket: Option<PathBuf>) -> io::Result<ExitCode> {
    match command {
        Commands::Daemon {
            state_dir,
            secret_key_file,
            diagnostic_unjailed,
            guest_assets,
            docker_socket,
            gvisor_runtime,
            require_isolation,
            gvisor_gpu_runtime,
            cache_limit_mib,
            builder_concurrency,
            registry_http_loopback,
            registry_ca,
            dns_upstream,
            egress_deny,
        } => {
            let mode = if diagnostic_unjailed {
                RuntimeMode::DiagnosticUnjailed
            } else {
                RuntimeMode::Jailed
            };
            if diagnostic_unjailed {
                eprintln!(
                    "DIAGNOSTIC ONLY: trusted fixtures run without jailer or host cgroup containment"
                );
            }
            let guest_assets = match guest_assets
                .or_else(|| env::var_os("CELL_GUEST_ASSETS").map(PathBuf::from))
            {
                Some(path) => Some(path),
                None => installation::current()?
                    .map(|installed| installed.release.join("share/cell/guests/builder.json")),
            };
            let docker = docker_socket
                .map(|socket| -> io::Result<Docker> {
                    let assets = guest_assets.as_deref().ok_or_else(|| {
                        io::Error::other("--docker-socket needs a guest asset bundle")
                    })?;
                    Ok(Docker {
                        socket,
                        agent: preparation::guest_agent(assets)?,
                        gvisor: gvisor_runtime,
                        minimum_isolation: require_isolation,
                        gvisor_gpu: gvisor_gpu_runtime,
                        gpus: Vec::new(),
                    })
                })
                .transpose()?;
            let paths = DriverPaths {
                cell: env::current_exe()?,
                firecracker: firecracker_paths(docker.is_some())?,
                docker,
            };
            let cache_limit_bytes = cache_limit_mib
                .map(|mib| {
                    mib.checked_mul(1024 * 1024)
                        .filter(|bytes| *bytes > 0)
                        .ok_or_else(|| io::Error::other("invalid cache limit"))
                })
                .transpose()?;
            let mut registry_options = cell_registry::RegistryOptions {
                insecure_registries: registry_http_loopback.into_iter().collect(),
                ..Default::default()
            };
            if registry_ca.len() > 16 {
                return Err(io::Error::other("at most 16 registry CA files are allowed"));
            }
            for path in registry_ca {
                use std::io::Read;
                let mut pem = Vec::new();
                File::open(path)?
                    .take(64 * 1024 + 1)
                    .read_to_end(&mut pem)?;
                if pem.len() > 64 * 1024 {
                    return Err(io::Error::other("registry CA exceeds 64 KiB"));
                }
                registry_options.root_certificates.push(pem);
            }
            api::serve(
                state_dir,
                socket.unwrap_or_else(|| context::DEFAULT_SOCKET.into()),
                mode,
                paths,
                api::DaemonOptions {
                    secret_key_file,
                    guest_assets,
                    cache_limit_bytes,
                    builder_concurrency,
                    registry: registry_options,
                    network: cell::egress::NetworkOptions {
                        dns_upstream,
                        protected_addresses: egress_deny,
                    },
                },
            )
            .await?;
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid command group",
            ));
        }
    }
    Ok(ExitCode::SUCCESS)
}

const INSTALL_HELP: &str = "Install a verified Cell archive first: python3 cell-node/libexec/install.py --archive cell-linux-amd64.tar.gz --sha256 SHA256 --user --diagnostic-unjailed. Then use the installed ~/.local/lib/cell/bin/cell. For an existing custom service, pass --user or --system, --unit NAME.service, and --socket /absolute/api.sock.";

pub(super) async fn up(
    user: bool,
    system: bool,
    unit: Option<String>,
    socket: Option<PathBuf>,
) -> io::Result<ExitCode> {
    let installed = installation::current()?;
    if installed.is_none() && !user && !system && unit.is_none() {
        return Err(io::Error::other(INSTALL_HELP));
    }
    let saved = installed.as_ref().map(|i| &i.service);
    let user = user || (!system && saved.is_some_and(|service| service.user));
    let unit = unit.unwrap_or_else(|| saved.map_or("cell.service", |s| &s.unit).to_owned());
    validate_unit(&unit)?;
    let matches_installation = saved.is_some_and(|s| s.user == user && s.unit == unit);
    if socket.is_none() && saved.is_some() && !matches_installation {
        return Err(io::Error::other(
            "the service override differs from this installation; pass --socket /absolute/api.sock for that service",
        ));
    }
    let socket = socket.unwrap_or_else(|| {
        saved.map_or_else(|| context::DEFAULT_SOCKET.into(), |s| s.socket.clone())
    });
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
        return Err(io::Error::other(format!(
            "{manager} service {unit} is not installed. {INSTALL_HELP}"
        )));
    }
    let expected_mode = saved.filter(|_| matches_installation).map(|s| {
        if s.diagnostic_unjailed {
            RuntimeMode::DiagnosticUnjailed
        } else {
            RuntimeMode::Jailed
        }
    });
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
                .map_err(|error| io::Error::other(format!("{error}; inspect {journal}")))?;
        }
    }
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if readiness(user, &unit, &socket, expected_mode).await? {
                return Ok::<(), io::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .map_err(|_| {
        io::Error::other(format!(
            "{manager} service {unit} did not become ready at {}; inspect {journal}",
            socket.display()
        ))
    })??;
    writeln!(
        output::stdout(),
        "Cell is ready at unix://{} ({manager} service {unit})",
        socket.display()
    )?;
    Ok(ExitCode::SUCCESS)
}

#[derive(serde::Deserialize)]
struct Health {
    api_version: u32,
    mode: RuntimeMode,
}

async fn readiness(
    user: bool,
    unit: &str,
    socket: &Path,
    expected_mode: Option<RuntimeMode>,
) -> io::Result<bool> {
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
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let mut active = None;
        let mut pid = None;
        for line in text.lines() {
            if let Some(value) = line.strip_prefix("ActiveState=") {
                if active.replace(value == "active").is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "systemctl returned duplicate ActiveState",
                    ));
                }
            } else if let Some(value) = line.strip_prefix("MainPID=") {
                let value: u32 = value.parse().map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "systemctl returned an invalid MainPID",
                    )
                })?;
                if pid.replace(value).is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "systemctl returned duplicate MainPID",
                    ));
                }
            }
        }
        let active = active.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "systemctl did not return ActiveState",
            )
        })?;
        let pid = pid.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "systemctl did not return MainPID",
            )
        })?;
        let Some(pid) = NonZeroU32::new(pid).filter(|_| active) else {
            return Ok(false);
        };
        let client = Client::for_local_process(socket.to_owned(), pid);
        let raw: serde_json::Value = match client.get("/v1/health").await {
            Ok(value) => value,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound
                        | io::ErrorKind::ConnectionRefused
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::BrokenPipe
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::UnexpectedEof
                ) =>
            {
                return Ok(false);
            }
            Err(error) => return Err(error),
        };
        let health: Health = serde_json::from_value(raw).map_err(|error| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "invalid Cell health response at {}: {error}",
                    socket.display()
                ),
            )
        })?;
        if health.api_version != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "unsupported Cell API version {} at {}; expected version 1",
                    health.api_version,
                    socket.display()
                ),
            ));
        }
        if expected_mode.is_some_and(|mode| mode != health.mode) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "service {unit} reports an execution mode different from its installation receipt; check the unit and socket"
                ),
            ));
        }
        Ok(true)
    };
    match tokio::time::timeout(Duration::from_secs(2), probe).await {
        Ok(result) => result,
        Err(_) => Ok(false),
    }
}

fn validate_unit(unit: &str) -> io::Result<()> {
    if unit.len() > 109
        || !unit.ends_with(".service")
        || !unit
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        || !unit
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
    {
        return Err(io::Error::other(
            "service name requires letters, digits, '.', '_', or '-', followed by .service",
        ));
    }
    Ok(())
}

async fn systemctl(user: bool, arguments: &[&str]) -> io::Result<Output> {
    let mut command = tokio::process::Command::new("systemctl");
    command
        .args(user.then_some("--user"))
        .args(arguments)
        .kill_on_drop(true)
        .stdin(Stdio::null());
    let output = tokio::time::timeout(Duration::from_secs(10), command.output()).await
        .map_err(|_| io::Error::other("systemctl timed out; check the selected systemd manager"))?
        .map_err(|error| io::Error::new(error.kind(), format!("cannot run systemctl: {error}; install systemd and start the selected service manager")))?;
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "systemctl {} failed: {}; ensure the {} service manager is available",
            arguments.first().copied().unwrap_or(""),
            String::from_utf8_lossy(&output.stderr).trim(),
            if user { "user" } else { "system" }
        )));
    }
    Ok(output)
}

#[derive(serde::Deserialize)]
struct Prerequisites {
    checks: Vec<Prerequisite>,
}

#[derive(serde::Deserialize)]
struct Prerequisite {
    name: String,
    status: String,
    detail: String,
    remedy: Option<String>,
}

async fn preflight(installed: &installation::Installation) -> io::Result<()> {
    let mut command = tokio::process::Command::new(installed.prefix.join("bin/cell-node"));
    command
        .args(["doctor", "--json", "--storage-path"])
        .arg(&installed.service.state_dir)
        .kill_on_drop(true)
        .stdin(Stdio::null());
    let output = tokio::time::timeout(Duration::from_secs(30), command.output())
        .await
        .map_err(|_| {
            io::Error::other(
                "host prerequisite checks timed out; run cell doctor --json for details",
            )
        })??;
    let report: Prerequisites = serde_json::from_slice(&output.stdout).map_err(|error| {
        io::Error::other(format!(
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
        return Err(io::Error::other(format!(
            "host prerequisites failed:\n{}",
            failures.join("\n")
        )));
    }
    let assets = installed.release.join("share/cell/guests/builder.json");
    preparation::validate_guest_assets(&assets).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!(
                "guest assets at {}: {error}; reinstall a compatible verified Cell archive",
                assets.display()
            ),
        )
    })?;
    Ok(())
}
