use std::{
    env,
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
    process::{self, Command},
};

use capsid_model::{AttemptId, RuntimeMode, WorkloadId};

use crate::error::{Error, Result};

const CGROUP_ROOT: &str = "/sys/fs/cgroup";

const SYSTEM_SLICE: &str = "system.slice";

// Where a user manager starts transient units, under its own control group.
const USER_SLICE: &str = "app.slice";

// The controllers behind a unit's memory, CPU, and task limits.
const LIMIT_CONTROLLERS: [&str; 3] = ["cpu", "memory", "pids"];

const CPU_WEIGHT_PER_VCPU: u64 = 100;

// The largest weight that cgroup v2 takes.
const MAX_CPU_WEIGHT: u64 = 10_000;

// How much of its memory a unit only gets slowly.
const SLOWED_PART: u64 = 16;

const MAX_SLOWED_MIB: u64 = 32;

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
            Some(ActiveState::Active | ActiveState::Activating)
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

// What an attempt's transient service may use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnitLimits {
    pub memory_mib: u64,

    pub vcpus: u64,

    pub tasks: u64,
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
        executable: &Path,
    ) -> Command {
        let UnitLimits {
            memory_mib,
            vcpus,
            tasks,
        } = limits;
        let mut command = self.command("systemd-run");
        command
            .args([
                "--quiet",
                "--collect",
                "--service-type=exec",
                "--property=Restart=no",
                "--property=KillMode=control-group",
            ])
            .arg(format!("--property=TasksMax={tasks}"))
            .arg(format!("--unit={}", unit_name(attempt)))
            .arg(format!("--property=MemoryMax={memory_mib}M"))
            // File data waiting for a slow disk counts too, and can't be
            // dropped. Close to the limit the unit slows down, rather than
            // being killed.
            .arg(format!(
                "--property=MemoryHigh={}M",
                memory_mib - (memory_mib / SLOWED_PART).min(MAX_SLOWED_MIB)
            ))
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

    // Runs `executable` as the publisher of a workload, which keeps its ports
    // open while the daemon restarts.
    pub fn run_publisher(&self, workload: WorkloadId, executable: &Path) -> Command {
        let mut command = self.command("systemd-run");
        command
            .args([
                "--quiet",
                "--collect",
                "--service-type=exec",
                "--property=Restart=no",
                "--property=TasksMax=64",
            ])
            .arg(format!("--unit=capsid-publisher-{workload}.service"))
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

        for (name, value) in env::vars_os() {
            let forwarded = name.to_str().is_some_and(|name| {
                matches!(name, "PATH" | "SSL_CERT_FILE" | "SSL_CERT_DIR")
                    || name.starts_with("CAPSID_")
            });
            if forwarded {
                let mut argument = OsString::from("--setenv=");
                argument.push(&name);
                argument.push("=");
                argument.push(&value);
                arguments.push(argument);
            }
        }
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

fn cgroup_path(group: &str) -> PathBuf {
    Path::new(CGROUP_ROOT).join(group.trim_start_matches('/'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_unit_properties_parse_from_systemctl_show() {
        let unit =
            Unit::parse("MainPID=42\nControlGroup=/system.slice/x.service\nActiveState=active\n");
        assert_eq!(unit.main_pid, Some(42));
        assert_eq!(
            unit.control_group.as_deref(),
            Some("/system.slice/x.service")
        );
        assert!(unit.is_running());
        assert!(!unit.is_inactive());
    }

    #[test]
    fn test_user_units_run_in_the_app_slice_without_a_network_namespace() {
        let attempt = AttemptId::new();
        let units = Units::User {
            control_group: "/user.slice/user-1000.slice/user@1000.service".to_owned(),
        };
        assert_eq!(
            units.control_group(attempt),
            format!(
                "/user.slice/user-1000.slice/user@1000.service/app.slice/{}",
                unit_name(attempt)
            )
        );
        assert_eq!(
            Units::System.control_group(attempt),
            format!("/system.slice/{}", unit_name(attempt))
        );
        let limits = UnitLimits {
            memory_mib: 512,
            vcpus: 2,
            tasks: 64,
        };
        let command = units.run_command(attempt, limits, Path::new("/usr/bin/capsid"));
        let arguments: Vec<_> = command
            .get_args()
            .map(|argument| argument.to_string_lossy())
            .collect();
        assert_eq!(arguments[0], "--user");
        assert!(arguments.contains(&"--property=CPUQuota=200%".into()));
        assert!(
            !arguments
                .iter()
                .any(|argument| argument.starts_with("--property=NetworkNamespacePath"))
        );
    }
}
