use std::{
    env,
    ffi::OsString,
    path::{Path, PathBuf},
    process::{self, Command},
};

use capsid_model::{AttemptId, WorkloadId};

use crate::error::{Error, Result};

const CGROUP_ROOT: &str = "/sys/fs/cgroup";

const SLICE: &str = "system.slice";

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

    fn parse(text: &str) -> Self {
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

// The arguments that put a transient unit in this process's network
// namespace and pass on the environment helpers need.
pub fn unit_environment() -> Vec<OsString> {
    let mut arguments = vec![OsString::from(format!(
        "--property=NetworkNamespacePath=/proc/{}/ns/net",
        process::id()
    ))];
    for (name, value) in env::vars_os() {
        let forwarded = name.to_str().is_some_and(|name| {
            matches!(name, "PATH" | "SSL_CERT_FILE" | "SSL_CERT_DIR") || name.starts_with("CAPSID_")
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

const CPU_WEIGHT_PER_VCPU: u64 = 100;

// How much of its memory a unit only gets slowly.
const SLOWED_PART: u64 = 16;

const MAX_SLOWED_MIB: u64 = 32;

// The largest weight that cgroup v2 takes.
const MAX_CPU_WEIGHT: u64 = 10_000;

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

// Runs `executable` as the attempt's transient service, bounded by what the
// attempt reserved; the caller appends the program's arguments.
pub fn run_command(attempt: AttemptId, limits: UnitLimits, executable: &Path) -> Command {
    let UnitLimits {
        memory_mib,
        vcpus,
        tasks,
    } = limits;
    let mut command = Command::new("systemd-run");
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
        // File data waiting for a slow disk counts too, and can't be dropped.
        // Close to the limit the unit slows down, rather than being killed.
        .arg(format!(
            "--property=MemoryHigh={}M",
            memory_mib - (memory_mib / SLOWED_PART).min(MAX_SLOWED_MIB)
        ))
        .arg(format!(
            "--property=CPUQuota={}%",
            vcpus.saturating_mul(100)
        ))
        // On a busy host, attempts share its CPUs in proportion to their vCPUs.
        .arg(format!(
            "--property=CPUWeight={}",
            vcpus
                .saturating_mul(CPU_WEIGHT_PER_VCPU)
                .clamp(1, MAX_CPU_WEIGHT)
        ))
        .args(unit_environment())
        .arg(executable);
    command
}

// Runs `executable` as the publisher of a workload, which keeps its ports open
// while the daemon restarts.
pub fn run_publisher(workload: WorkloadId, executable: &Path) -> Command {
    let mut command = Command::new("systemd-run");
    command
        .args([
            "--quiet",
            "--collect",
            "--service-type=exec",
            "--property=Restart=no",
            "--property=TasksMax=64",
        ])
        .arg(format!("--unit=capsid-publisher-{workload}.service"))
        .args(unit_environment())
        .arg(executable);
    command
}

pub fn slice_cgroup(attempt: AttemptId) -> String {
    format!("{SLICE}/{}", unit_name(attempt))
}

pub fn control_group(attempt: AttemptId) -> String {
    format!("/{}", slice_cgroup(attempt))
}

pub fn cgroup_directory(attempt: AttemptId) -> PathBuf {
    Path::new(CGROUP_ROOT).join(slice_cgroup(attempt))
}

pub fn show(attempt: AttemptId) -> Result<Option<Unit>> {
    let output = Command::new("systemctl")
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

pub fn is_inactive(attempt: AttemptId) -> Result<bool> {
    Ok(show(attempt)?.is_some_and(|unit| unit.is_inactive()))
}

pub fn is_stopped(attempt: AttemptId) -> Result<bool> {
    Ok(is_inactive(attempt)? && !cgroup_directory(attempt).try_exists()?)
}

pub fn stop(attempt: AttemptId) -> Result<()> {
    // A transient unit whose main process died is already gone, and stopping
    // it fails with "not loaded"; that is the state a stop asks for.
    if Command::new("systemctl")
        .arg("stop")
        .arg(unit_name(attempt))
        .status()?
        .success()
        || is_stopped(attempt)?
    {
        Ok(())
    } else {
        Err(Error::internal("systemd could not stop the VM unit"))
    }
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
}
