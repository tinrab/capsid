//! Non-mutating checks for the current process's ability to run a compute worker.

use std::{
    env::consts::{ARCH, OS},
    path::PathBuf,
};

use serde::Serialize;

/// Inputs for host qualification. Paths refer to the machine being checked.
#[derive(Debug)]
pub struct DoctorOptions {
    /// Existing directory on the filesystem intended for instance storage.
    pub storage_path: PathBuf,
    /// Minimum available bytes, including headroom for the first VM.
    pub minimum_free_bytes: u64,
    /// The Docker Engine API socket, when this host runs `docker` instances.
    pub docker_socket: Option<PathBuf>,
    /// The Docker runtime meant for gVisor instances.
    pub gvisor_runtime: Option<String>,
    /// The Docker runtime meant for gVisor instances with GPUs.
    pub gvisor_gpu_runtime: Option<String>,
}

/// Outcome of an individual prerequisite check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckStatus {
    /// The prerequisite was observed to hold.
    Passed,
    /// The prerequisite failed or could not be established.
    Failed,
}

/// One check and its actionable diagnostic.
#[derive(Debug, Serialize)]
pub struct Check {
    /// Stable check identifier for machine consumers.
    pub name: &'static str,
    /// Observed outcome.
    pub status: CheckStatus,
    /// Observations, including failure details where available.
    pub detail: String,
    /// Suggested operator action on failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remedy: Option<&'static str>,
}

impl Check {
    fn from_result(
        name: &'static str,
        result: Result<String, String>,
        remedy: &'static str,
    ) -> Self {
        match result {
            Ok(detail) => Self {
                name,
                status: CheckStatus::Passed,
                detail,
                remedy: None,
            },
            Err(detail) => Self {
                name,
                status: CheckStatus::Failed,
                detail,
                remedy: Some(remedy),
            },
        }
    }
}

/// Versioned diagnostic output. A passing report is not a jailed-boot proof.
#[derive(Debug, Serialize)]
pub struct DoctorReport {
    /// Schema version of this report.
    pub schema_version: u32,
    /// Individual prerequisite checks, including any blocked checks.
    pub checks: Vec<Check>,
}

impl DoctorReport {
    /// Whether every prerequisite passed for the current execution identity.
    pub fn passed(&self) -> bool {
        !self.checks.is_empty() && self.checks.iter().all(|c| c.status == CheckStatus::Passed)
    }
}

/// Inspect host prerequisites without changing permissions or configuration.
///
/// The KVM probe creates an empty VM and releases its descriptors immediately.
/// This checks the current identity, not a future installed privileged helper.
pub fn inspect(options: &DoctorOptions) -> DoctorReport {
    let platform = if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        Ok("Linux x86-64".to_owned())
    } else {
        Err(format!("{} {} is not a supported compute host", OS, ARCH))
    };
    let mut report = DoctorReport {
        schema_version: 1,
        checks: vec![Check::from_result(
            "platform",
            platform,
            "Use a Linux x86-64 compute host. Clients will not require local KVM.",
        )],
    };
    #[cfg(target_os = "linux")]
    linux::inspect(options, &mut report);
    #[cfg(not(target_os = "linux"))]
    let _ = options;
    report
}

#[cfg(target_os = "linux")]
mod linux {
    use std::{
        env, fs,
        io::Read,
        os::unix::fs::PermissionsExt,
        path::{Path, PathBuf},
        process::{Command, Stdio},
        thread,
        time::{Duration, Instant},
    };

    use cell_image::FIRECRACKER_VERSION;

    use super::{Check, DoctorOptions, DoctorReport};
    use crate::runtime::docker;

    pub(super) fn inspect(options: &DoctorOptions, report: &mut DoctorReport) {
        if let Some(socket) = &options.docker_socket {
            report.checks.push(Check::from_result(
                "docker",
                docker::engine(socket).map_err(|error| error.to_string()),
                "Run Docker Engine 25 or newer with cgroup v2, and give the worker access to its socket.",
            ));
            if let Some(runtime) = &options.gvisor_runtime {
                report.checks.push(Check::from_result(
                    "gvisor",
                    docker::gvisor_arguments(socket, runtime, false)
                        .map_err(|error| error.to_string()),
                    "Register the runtime in the Docker daemon configuration with --host-uds=all and --overlay2=none among its runtimeArgs.",
                ));
            }
            if let Some(runtime) = &options.gvisor_gpu_runtime {
                report.checks.push(Check::from_result(
                    "gvisor_gpu",
                    docker::gvisor_arguments(socket, runtime, true)
                        .map_err(|error| error.to_string()),
                    "Register the runtime with --nvproxy, --host-uds=all, and --overlay2=none, and pin --nvproxy-driver-version to the host's NVIDIA driver or leave it out to detect it.",
                ));
            }
        }
        report.checks.push(Check::from_result(
            "kvm",
            probe_kvm(),
            "Expose usable /dev/kvm and grant the worker access; a VPS may require nested virtualization.",
        ));
        report.checks.push(Check::from_result(
            "systemd",
            systemd(),
            "Run on a host booted with systemd and an accessible system manager.",
        ));
        report.checks.push(Check::from_result(
            "cgroup_v2",
            cgroups(),
            "Enable a writable cgroup v2 hierarchy with cpu, memory, and pids controllers for the worker.",
        ));
        report.checks.push(Check::from_result(
            "jailer_permissions",
            privileges(),
            "Run qualification under the intended privileged service identity on the host. NoNewPrivs prevents sudo escalation from this session.",
        ));
        for binary in ["firecracker", "jailer"] {
            report.checks.push(Check::from_result(
                binary,
                runtime_binary(binary),
                "Restore the matching Firecracker and jailer from a verified Cell archive; developers can use nix develop.",
            ));
        }
        for binary in ["systemd-run", "mkfs.ext4"] {
            report.checks.push(Check::from_result(
                binary,
                executable(binary).map(|p| p.display().to_string()),
                "Install the required host utility or restore the bundled formatter from a verified Cell archive; developers can use nix develop.",
            ));
        }
        report.checks.push(Check::from_result(
            "storage",
            storage(options),
            "Select an existing writable storage directory with sufficient free space using --storage-path.",
        ));
    }

    fn probe_kvm() -> Result<String, String> {
        let kvm = kvm_ioctls::Kvm::new().map_err(|e| format!("open /dev/kvm: {e}"))?;
        let version = kvm.get_api_version();
        if version != 12 {
            return Err(format!(
                "unsupported KVM API version {version}; expected 12"
            ));
        }
        let vm = kvm.create_vm().map_err(|e| format!("KVM_CREATE_VM: {e}"))?;
        drop(vm);
        Ok(format!(
            "KVM API {version}; created and released an empty VM"
        ))
    }

    fn executable(name: &str) -> Result<PathBuf, String> {
        let path = env::var_os("PATH").unwrap_or_default();
        env::split_paths(&path)
            .map(|dir| dir.join(name))
            .find(|p| {
                p.metadata()
                    .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
            })
            .ok_or_else(|| format!("{name} is not executable on PATH"))
    }

    // These fixed host utilities produce small outputs. Bound their execution time
    // so an unavailable system manager cannot hang the whole diagnostic command.
    fn output(program: &Path, args: &[&str]) -> Result<String, String> {
        let mut child = Command::new(program)
            .args(args)
            .env("LC_ALL", "C")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|e| format!("{}: {e}", program.display()))?;
        let deadline = Instant::now() + Duration::from_secs(3);
        let status = loop {
            match child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) if Instant::now() < deadline => thread::sleep(Duration::from_millis(10)),
                result => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(format!(
                        "{} timed out or failed to wait: {result:?}",
                        program.display()
                    ));
                }
            }
        };
        if !status.success() {
            return Err(format!("{} exited with {status}", program.display()));
        }
        let mut text = String::new();
        if let Some(stdout) = child.stdout.take() {
            stdout
                .take(8192)
                .read_to_string(&mut text)
                .map_err(|e| e.to_string())?;
        }
        Ok(text.trim().to_owned())
    }

    fn runtime_binary(name: &str) -> Result<String, String> {
        let path = executable(name)?;
        let bytes = fs::read(&path).map_err(|e| e.to_string())?;
        let elf = goblin::elf::Elf::parse(&bytes).map_err(|e| e.to_string())?;
        if elf.interpreter.is_some() || !elf.libraries.is_empty() {
            return Err(format!(
                "{} requires a dynamic loader or shared libraries",
                path.display()
            ));
        }
        let version = output(&path, &["--version"])?;
        let expected_name = if name == "firecracker" {
            "Firecracker"
        } else {
            "Jailer"
        };
        let expected = format!("{expected_name} v{FIRECRACKER_VERSION}");
        if version.lines().next() != Some(expected.as_str()) {
            return Err(format!("expected {expected}; got {version:?}"));
        }
        Ok(format!("{expected}; static ELF; {}", path.display()))
    }

    fn systemd() -> Result<String, String> {
        let init = fs::read_to_string("/proc/1/comm").map_err(|e| e.to_string())?;
        if init.trim() != "systemd" {
            return Err(format!("PID 1 is {}, not systemd", init.trim()));
        }
        let version = output(
            &executable("systemctl")?,
            &[
                "--system",
                "show",
                "--property=Version",
                "--value",
                "--no-pager",
            ],
        )?;
        if version.is_empty() {
            return Err("system manager returned no version".to_owned());
        }
        Ok(format!("system manager accessible, version {version}"))
    }

    fn cgroups() -> Result<String, String> {
        let root = Path::new("/sys/fs/cgroup");
        let controllers =
            fs::read_to_string(root.join("cgroup.controllers")).map_err(|e| e.to_string())?;
        for needed in ["cpu", "memory", "pids"] {
            if !controllers.split_whitespace().any(|c| c == needed) {
                return Err(format!("missing {needed} controller"));
            }
        }
        let stat = rustix::fs::statvfs(root).map_err(|e| e.to_string())?;
        if stat.f_flag.contains(rustix::fs::StatVfsMountFlags::RDONLY) {
            return Err("cgroup v2 hierarchy is read-only".to_owned());
        }
        Ok(format!(
            "cgroup v2; available controllers: {}. Run the jailed smoke test to verify delegation",
            controllers.trim()
        ))
    }

    fn privileges() -> Result<String, String> {
        let status = fs::read_to_string("/proc/self/status").map_err(|e| e.to_string())?;
        let field = |name: &str| {
            status
                .lines()
                .find_map(|l| l.strip_prefix(name))
                .map(str::trim)
        };
        let caps = field("CapEff:").ok_or("missing CapEff")?;
        let caps = u64::from_str_radix(caps, 16).map_err(|e| e.to_string())?;
        let required = [0, 1, 6, 7, 18, 21, 27]
            .iter()
            .fold(0u64, |mask, bit| mask | (1 << bit));
        if !rustix::process::geteuid().is_root() || caps & required != required {
            return Err(format!(
                "jailer needs root with CHOWN, DAC_OVERRIDE, SETGID, SETUID, SYS_CHROOT, SYS_ADMIN, MKNOD; euid={}, CapEff={caps:x}, NoNewPrivs={}",
                rustix::process::geteuid().as_raw(),
                field("NoNewPrivs:").unwrap_or("unknown")
            ));
        }
        Ok("root with required jailer capabilities; namespace operations still require the jailed smoke test".to_owned())
    }

    fn storage(options: &DoctorOptions) -> Result<String, String> {
        if !options.storage_path.is_dir() {
            return Err(format!(
                "{} is not an existing directory",
                options.storage_path.display()
            ));
        }
        let stat = rustix::fs::statvfs(&options.storage_path).map_err(|e| e.to_string())?;
        if stat.f_flag.contains(rustix::fs::StatVfsMountFlags::RDONLY) {
            return Err("storage filesystem is read-only".to_owned());
        }
        rustix::fs::access(
            &options.storage_path,
            rustix::fs::Access::WRITE_OK | rustix::fs::Access::EXEC_OK,
        )
        .map_err(|e| format!("storage directory access: {e}"))?;
        let bytes = stat.f_bavail.saturating_mul(stat.f_frsize);
        if bytes < options.minimum_free_bytes {
            return Err(format!(
                "{bytes} bytes available; need at least {}",
                options.minimum_free_bytes
            ));
        }
        Ok(format!(
            "{}: {bytes} bytes available; no capacity reserved by this check",
            options.storage_path.display()
        ))
    }
}
