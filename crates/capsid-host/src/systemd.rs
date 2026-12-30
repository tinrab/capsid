use std::{
    env,
    ffi::OsString,
    fs, io, iter,
    path::{Path, PathBuf},
    process::{self, Command, Stdio},
    time::Duration,
};

use capsid_core::units::MIB;
use capsid_model::{AttemptId, RuntimeMode, WorkloadId};
use capsid_protocol::ContentDigest;

use crate::error::{Error, Result};

const CGROUP_ROOT: &str = "/sys/fs/cgroup";

const OWN_CGROUP: &str = "/proc/self/cgroup";

const SYSTEM_SLICE: &str = "system.slice";

// Where a user manager starts transient units, under its own control group.
const USER_SLICE: &str = "app.slice";

// What a daemon under the system's manager needs to reach the other controllers
// and to stop what it runs.
const NEEDED_UNITS: &str = "network.target network-online.target docker.service";

// The controllers behind a unit's memory, CPU, and task limits.
const LIMIT_CONTROLLERS: [&str; 3] = ["cpu", "memory", "pids"];

const CPU_WEIGHT_PER_VCPU: u64 = 100;

// The largest weight that cgroup v2 takes.
const MAX_CPU_WEIGHT: u64 = 10_000;

// How much of its memory a unit only gets slowly.
const SLOWED_PART: u64 = 16;

const MAX_SLOWED_MIB: u64 = 32;

// What every attempt gets to end when the host goes down.
const LEAST_STOP_TIMEOUT: Duration = Duration::from_secs(30);

// How much longer an attempt's unit may take than its program, to write its
// disks and to say how it ended.
const FLUSH_MARGIN: Duration = Duration::from_secs(30);

// The digits of a state directory's digest that tell its units apart.
const UNIT_DIGITS: usize = 12;

// Above the 200 of the user's own services, so an attempt goes first.
const OOM_SCORE_ADJUST: i32 = 500;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActiveState {
    Active,

    Activating,

    Deactivating,

    Inactive,

    Failed,

    Other,
}

impl ActiveState {
    fn parse(value: &str) -> Self {
        match value {
            "active" => Self::Active,
            "activating" => Self::Activating,
            "deactivating" => Self::Deactivating,
            "inactive" => Self::Inactive,
            "failed" => Self::Failed,
            _ => Self::Other,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Unit {
    // Zero for a unit without a process.
    pub main_pid: Option<u32>,

    pub control_group: Option<String>,

    pub active_state: Option<ActiveState>,
}

impl Unit {
    pub fn is_running(&self) -> bool {
        matches!(
            self.active_state,
            Some(ActiveState::Active | ActiveState::Activating | ActiveState::Deactivating)
        )
    }

    pub fn is_inactive(&self) -> bool {
        matches!(
            self.active_state,
            Some(ActiveState::Inactive | ActiveState::Failed)
        )
    }

    // Reads what `systemctl show` printed.
    pub fn parse(text: &str) -> Self {
        let mut unit = Self::default();
        for line in text.lines() {
            if let Some(pid) = line.strip_prefix("MainPID=") {
                unit.main_pid = pid.parse().ok();
            } else if let Some(group) = line.strip_prefix("ControlGroup=") {
                unit.control_group = Some(group.to_owned());
            } else if let Some(state) = line.strip_prefix("ActiveState=") {
                unit.active_state = Some(ActiveState::parse(state));
            }
        }
        unit
    }
}

pub fn unit_name(attempt: AttemptId) -> String {
    format!("capsid-vm-{attempt}.service")
}

// The unit that empties the host of what runs from `state_dir` before the host
// goes down.
fn shutdown_unit_name(state_dir: &Path) -> String {
    format!("capsid-shutdown-{}.service", state_digits(state_dir))
}

// The unit between the attempts of `state_dir` and its shutdown unit. Systemd
// keeps a unit that a running one is ordered against, so the shutdown unit
// could not be replaced if attempts named it.
fn order_unit_name(state_dir: &Path) -> String {
    format!("capsid-shutdown-{}-order.service", state_digits(state_dir))
}

fn state_digits(state_dir: &Path) -> String {
    let digest = ContentDigest::of(state_dir.as_os_str().as_encoded_bytes());
    digest.hex()[..UNIT_DIGITS].to_owned()
}

// The unit that this process runs in.
fn own_unit() -> Result<Option<String>> {
    let groups = fs::read_to_string(OWN_CGROUP)?;
    Ok(groups
        .trim()
        .rsplit('/')
        .next()
        .filter(|name| {
            name.rsplit_once('.')
                .is_some_and(|(_, kind)| matches!(kind, "service" | "scope"))
        })
        .map(str::to_owned))
}

// A command line as unit files have it, which keeps every argument as it is.
fn command_line(program: &Path, arguments: &[OsString]) -> Result<String> {
    let words: Vec<String> = iter::once(program.as_os_str())
        .chain(arguments.iter().map(OsString::as_os_str))
        .map(|word| {
            let text = word.to_str().ok_or_else(|| {
                Error::unsupported(format!(
                    "systemd takes no command with \"{}\", which is not UTF-8",
                    word.display()
                ))
            })?;
            let escaped = text.replace('\\', "\\\\").replace('"', "\\\"");
            Ok(format!("\"{escaped}\""))
        })
        .collect::<Result<_>>()?;
    Ok(words.join(" "))
}

// What an attempt's transient service may use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnitLimits {
    pub memory_mib: u64,

    // What it gets of its memory now, which `Units::grant_memory` changes.
    pub granted_mib: u64,

    pub vcpus: u64,

    pub tasks: u64,

    // How long its program may take to end.
    pub stop_grace_ms: u64,
}

// The systemd manager that runs attempts as transient units: the system's on
// a jailed host, and on a confined one the user's, which starts them under its
// own control group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Units {
    System,

    User { control_group: String },
}

impl Units {
    pub fn find(mode: RuntimeMode) -> Result<Self> {
        match mode {
            RuntimeMode::Jailed => Ok(Self::System),
            RuntimeMode::Confined => Self::user(),
        }
    }

    fn user() -> Result<Self> {
        let output = Command::new("systemctl")
            .args(["--user", "show", "--property=ControlGroup"])
            .output()?;
        let control_group = String::from_utf8_lossy(&output.stdout)
            .trim()
            .strip_prefix("ControlGroup=")
            .filter(|group| output.status.success() && !group.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| {
                Error::unsupported(
                    "confined VMs run as units of the user's systemd manager, which did not answer",
                )
            })?;
        let delegated =
            fs::read_to_string(cgroup_path(&control_group).join("cgroup.subtree_control"))?;
        if let Some(missing) = LIMIT_CONTROLLERS.iter().find(|controller| {
            !delegated
                .split_whitespace()
                .any(|name| name == **controller)
        }) {
            return Err(Error::unsupported(format!(
                "the user's systemd manager does not delegate the {missing} controller that a confined VM's limits need"
            )));
        }
        Ok(Self::User { control_group })
    }

    fn command(&self, program: &str) -> Command {
        let mut command = Command::new(program);
        if let Self::User { .. } = self {
            command.arg("--user");
        }
        command
    }

    // Runs `executable` as the attempt's transient service, bounded by what
    // the attempt reserved; the caller appends the program's arguments.
    pub fn run_command(
        &self,
        attempt: AttemptId,
        limits: UnitLimits,
        state_dir: &Path,
        executable: &Path,
    ) -> Command {
        let UnitLimits {
            memory_mib,
            granted_mib,
            vcpus,
            tasks,
            stop_grace_ms,
        } = limits;
        let stop_timeout =
            Duration::from_millis(stop_grace_ms).max(LEAST_STOP_TIMEOUT) + FLUSH_MARGIN;
        let mut command = self.command("systemd-run");
        command
            .args([
                "--quiet",
                "--collect",
                "--service-type=exec",
                "--property=Restart=no",
                // The supervisor alone hears of a stop, and ends the rest.
                "--property=KillMode=mixed",
            ])
            .arg(format!(
                "--property=TimeoutStopSec={}",
                stop_timeout.as_secs()
            ))
            .arg(before_shutdown(state_dir))
            .arg(format!("--property=TasksMax={tasks}"))
            .arg(format!("--unit={}", unit_name(attempt)))
            .arg(format!("--property=MemoryMax={memory_mib}M"))
            .arg(format!("--property={}", soft_limit(granted_mib)))
            // If the host runs out of memory all the same, the kernel stops an
            // attempt rather than the daemon.
            .arg(format!("--property=OOMScoreAdjust={OOM_SCORE_ADJUST}"))
            .arg(format!(
                "--property=CPUQuota={}%",
                vcpus.saturating_mul(100)
            ))
            // On a busy host, attempts share its CPUs in proportion to their
            // vCPUs.
            .arg(format!(
                "--property=CPUWeight={}",
                vcpus
                    .saturating_mul(CPU_WEIGHT_PER_VCPU)
                    .clamp(1, MAX_CPU_WEIGHT)
            ))
            .args(self.unit_environment())
            .arg(executable);
        command
    }

    // Changes what a running attempt gets of its memory. It stands still while
    // it needs more.
    pub fn grant_memory(&self, attempt: AttemptId, granted_mib: u64) -> Result<()> {
        let status = self
            .command("systemctl")
            .args(["set-property", "--runtime"])
            .arg(unit_name(attempt))
            .arg(soft_limit(granted_mib))
            .status()?;
        if status.success() {
            Ok(())
        } else {
            Err(Error::internal(
                "systemd could not change the memory limit of a VM unit",
            ))
        }
    }

    // What the attempt's unit gets of its memory now, or a little more.
    pub fn granted_memory_mib(&self, attempt: AttemptId) -> io::Result<u64> {
        let limit = fs::read_to_string(self.cgroup_directory(attempt).join("memory.high"))?;
        // A unit without a limit has `max`.
        Ok(limit.trim().parse::<u64>().map_or(u64::MAX, |bytes| {
            (bytes / MIB).saturating_add(MAX_SLOWED_MIB)
        }))
    }

    // Runs `executable` as the publisher of a workload, which keeps its ports
    // open while the daemon restarts.
    pub fn run_publisher(
        &self,
        workload: WorkloadId,
        state_dir: &Path,
        executable: &Path,
    ) -> Command {
        let mut command = self.command("systemd-run");
        command
            .args([
                "--quiet",
                "--collect",
                "--service-type=exec",
                "--property=Restart=no",
                "--property=TasksMax=64",
            ])
            .arg(before_shutdown(state_dir))
            .arg(format!("--unit=capsid-publisher-{workload}.service"))
            .args(self.unit_environment())
            .arg(executable);
        command
    }

    // Has the manager run `program` when it goes down, for at most `limit`, before
    // it ends the attempts of `state_dir` or this process. It takes the place of
    // what an earlier daemon had run then.
    pub fn run_at_shutdown(
        &self,
        state_dir: &Path,
        program: &Path,
        arguments: &[OsString],
        limit: Duration,
    ) -> Result<()> {
        let name = shutdown_unit_name(state_dir);
        // It isn't there after a boot, which systemctl fails for.
        self.command("systemctl")
            .args(["stop", &name])
            .stderr(Stdio::null())
            .status()?;
        let order = order_unit_name(state_dir);
        self.keep_active(&order)?;
        let mut after = format!("{order} {}", own_unit()?.unwrap_or_default());
        if *self == Self::System {
            after = format!("{after} {NEEDED_UNITS}");
        }

        // The colon keeps a `$` in an argument as it is.
        let stop = format!(":{}", command_line(program, arguments)?);
        let status = self
            .command("systemd-run")
            .args([
                "--quiet",
                "--collect",
                "--service-type=oneshot",
                "--remain-after-exit",
            ])
            .arg(format!("--unit={name}"))
            .arg(format!("--property=After={after}"))
            .arg(format!("--property=TimeoutStopSec={}", limit.as_secs()))
            .arg(format!("--property=ExecStop={stop}"))
            .args(forwarded_environment())
            .arg("true")
            .status()?;
        if status.success() {
            Ok(())
        } else {
            Err(Error::internal(
                "systemd did not take the unit that empties this host before it goes down",
            ))
        }
    }

    // Starts a unit that does nothing, unless it is active.
    fn keep_active(&self, name: &str) -> Result<()> {
        // It isn't there after a boot, which systemctl fails for.
        let started = self
            .command("systemctl")
            .args(["start", name])
            .stderr(Stdio::null())
            .status()?
            .success();
        if started
            || self
                .command("systemd-run")
                .args([
                    "--quiet",
                    "--collect",
                    "--service-type=oneshot",
                    "--remain-after-exit",
                ])
                .arg(format!("--unit={name}"))
                .arg("true")
                .status()?
                .success()
        {
            Ok(())
        } else {
            Err(Error::internal(format!("systemd did not start {name}")))
        }
    }

    // Whether the manager ends everything it runs.
    pub fn is_stopping(&self) -> Result<bool> {
        let output = self
            .command("systemctl")
            .arg("is-system-running")
            .output()?;
        Ok(output.stdout.trim_ascii() == b"stopping")
    }

    // Runs `executable` for the attempt in a unit without its limits, and waits
    // until it ends.
    pub fn run_beside(&self, attempt: AttemptId, executable: &Path) -> Command {
        let mut command = self.command("systemd-run");
        command
            .args(["--quiet", "--collect", "--service-type=oneshot"])
            .arg(format!("--unit=capsid-vm-{attempt}-beside.service"))
            .args(self.unit_environment())
            .arg(executable);
        command
    }

    // The environment helpers need. The system manager also puts a unit in
    // this process's network namespace; a user unit joins this process's
    // namespaces itself, since its manager may not.
    fn unit_environment(&self) -> Vec<OsString> {
        let mut arguments = Vec::new();
        if *self == Self::System {
            arguments.push(OsString::from(format!(
                "--property=NetworkNamespacePath=/proc/{}/ns/net",
                process::id()
            )));
        }

        arguments.extend(forwarded_environment());
        arguments
    }

    pub fn slice_cgroup(&self, attempt: AttemptId) -> String {
        let slice = match self {
            Self::System => SYSTEM_SLICE.to_owned(),
            Self::User { control_group } => {
                format!("{}/{USER_SLICE}", control_group.trim_start_matches('/'))
            }
        };
        format!("{slice}/{}", unit_name(attempt))
    }

    pub fn control_group(&self, attempt: AttemptId) -> String {
        format!("/{}", self.slice_cgroup(attempt))
    }

    pub fn cgroup_directory(&self, attempt: AttemptId) -> PathBuf {
        cgroup_path(&self.slice_cgroup(attempt))
    }

    pub fn show(&self, attempt: AttemptId) -> Result<Option<Unit>> {
        let output = self
            .command("systemctl")
            .args([
                "show",
                "--property=MainPID",
                "--property=ControlGroup",
                "--property=ActiveState",
            ])
            .arg(unit_name(attempt))
            .output()?;
        Ok(output
            .status
            .success()
            .then(|| Unit::parse(&String::from_utf8_lossy(&output.stdout))))
    }

    pub fn is_inactive(&self, attempt: AttemptId) -> Result<bool> {
        Ok(self.show(attempt)?.is_some_and(|unit| unit.is_inactive()))
    }

    pub fn is_stopped(&self, attempt: AttemptId) -> Result<bool> {
        Ok(self.is_inactive(attempt)? && !self.cgroup_directory(attempt).try_exists()?)
    }

    pub fn stop(&self, attempt: AttemptId) -> Result<()> {
        // A transient unit whose main process died is already gone, and
        // stopping it fails with "not loaded"; that is the state a stop asks
        // for.
        if self
            .command("systemctl")
            .arg("stop")
            .arg(unit_name(attempt))
            .status()?
            .success()
            || self.is_stopped(attempt)?
        {
            Ok(())
        } else {
            Err(Error::internal("systemd could not stop the VM unit"))
        }
    }
}

// What a unit gets of this process's environment.
fn forwarded_environment() -> impl Iterator<Item = OsString> {
    env::vars_os()
        .filter(|(name, _)| {
            name.to_str().is_some_and(|name| {
                matches!(name, "PATH" | "SSL_CERT_FILE" | "SSL_CERT_DIR")
                    || name.starts_with("CAPSID_")
            })
        })
        .map(|(name, value)| {
            let mut argument = OsString::from("--setenv=");
            argument.push(&name);
            argument.push("=");
            argument.push(&value);
            argument
        })
}

// Units stop in the reverse order, so this one stops once the host is empty.
fn before_shutdown(state_dir: &Path) -> String {
    format!("--property=Before={}", order_unit_name(state_dir))
}

// File data waiting for a slow disk counts too, and can't be dropped. Close to
// what it was granted the unit slows down, rather than being killed.
fn soft_limit(granted_mib: u64) -> String {
    format!(
        "MemoryHigh={}M",
        granted_mib - (granted_mib / SLOWED_PART).min(MAX_SLOWED_MIB)
    )
}

fn cgroup_path(group: &str) -> PathBuf {
    Path::new(CGROUP_ROOT).join(group.trim_start_matches('/'))
}
