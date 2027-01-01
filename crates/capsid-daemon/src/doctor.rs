use std::{
    borrow::Cow,
    env::{
        self,
        consts::{ARCH, OS},
    },
    error::Error,
    fs,
    io::Read,
    ops::Range,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::Duration,
};

use capsid_core::{ErrorReport, named_enum, poll_until, units::GIB};
use capsid_host::{
    effective_capabilities, find_executable, find_executable_in,
    secret::{KeyDirectory, MEMORY},
    systemd::Units,
    userfault,
};
use capsid_model::{RuntimeMode, versions};
use capsid_preparation as preparation;
use capsid_runtime::{
    docker::Engine,
    firecracker,
    gvisor::{self, Gvisor},
    host::Host,
};
use rustix::{
    fs::{Access, StatVfsMountFlags, access, statvfs},
    process,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug)]
pub struct DoctorOptions {
    // Whether the host runs instances, or only a controller.
    pub worker: bool,

    // Where to look for Firecracker and the jailer before `PATH`.
    pub release_directories: Vec<PathBuf>,

    pub storage_path: PathBuf,

    pub docker_socket: Option<PathBuf>,

    pub runsc: Option<PathBuf>,

    pub host_runtime: bool,

    pub edge_shared: bool,

    pub guest_assets: Option<PathBuf>,
}

#[derive(Debug, Error)]
enum ProbeError {
    #[error("{0}")]
    Unmet(String),
    #[error("{operation}")]
    Failed {
        operation: String,
        source: Box<dyn Error + Send + Sync>,
    },
}

// Whether the storage directory is writable and has enough free space.
pub const STORAGE_CHECK: &str = "storage";

// Starting value: a few images with the disks that VMs boot of them.
const MINIMUM_FREE_BYTES: u64 = 16 * GIB;

const DOCKER_REMEDY: &str =
    "Run Docker Engine 25 or newer with cgroup v2, and give the worker access to its socket.";

const GVISOR_REMEDY: &str = "Put a working runsc of release-20261130.0 or later on PATH, or name it with --runsc, as https://capsid.rabzelj.com/docs/guides/add-a-runtime#gvisor describes; without root it also needs unprivileged user namespaces.";

// In these releases of gVisor, bugs that were published in December 2026 let an
// image become root on the host.
const UNSAFE_GVISOR: Range<&str> = "release-20261019.0".."release-20261130.0";

// What a `runsc` says that was built without the name of its release, such as
// that of nixpkgs.
const UNNAMED_GVISOR: &str = "VERSION_MISSING";

const MAX_MAP_COUNT: &str = "/proc/sys/vm/max_map_count";

const MAX_USER_NAMESPACES: &str = "/proc/sys/user/max_user_namespaces";

// The kernel's old default, 65530, is too low for sandboxes with large models.
const MINIMUM_MAP_COUNT: u64 = 262_144;

const KVM_API_VERSION: i32 = 12;

// These fixed host utilities produce small outputs. Bound their execution time
// so an unavailable system manager cannot hang the whole diagnostic command.
const OUTPUT_TIMEOUT: Duration = Duration::from_secs(3);

const OUTPUT_POLL_INTERVAL: Duration = Duration::from_millis(10);

const MAX_OUTPUT_BYTES: u64 = 8192;

// CHOWN, DAC_OVERRIDE, SETGID, SETUID, SYS_CHROOT, SYS_ADMIN, and MKNOD, the
// capabilities the jailer needs; the bit numbers are from linux/capability.h.
const JAILER_CAPABILITIES: [u32; 7] = [0, 1, 6, 7, 18, 21, 27];

fn failed<E: Into<Box<dyn Error + Send + Sync>>>(
    operation: impl Into<String>,
) -> impl FnOnce(E) -> ProbeError {
    let operation = operation.into();
    move |error| ProbeError::Failed {
        operation,
        source: error.into(),
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum CheckStatus {
        Passed = "passed",
        Failed = "failed",
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Check {
    pub name: Cow<'static, str>,

    pub status: CheckStatus,

    pub detail: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remedy: Option<Cow<'static, str>>,
}

impl Check {
    fn from_result(
        name: &'static str,
        result: Result<String, ProbeError>,
        remedy: &'static str,
    ) -> Self {
        match result {
            Ok(detail) => Self {
                name: name.into(),
                status: CheckStatus::Passed,
                detail,
                remedy: None,
            },
            Err(error) => Self {
                name: name.into(),
                status: CheckStatus::Failed,
                detail: error.report().to_string(),
                remedy: Some(remedy.into()),
            },
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DoctorReport {
    pub schema_version: u32,

    pub checks: Vec<Check>,
}

impl DoctorReport {
    pub fn passed(&self) -> bool {
        !self.checks.is_empty() && self.checks.iter().all(|c| c.status == CheckStatus::Passed)
    }
}

pub fn inspect(options: &DoctorOptions) -> DoctorReport {
    let platform = if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        Ok("Linux x86-64".to_owned())
    } else {
        Err(ProbeError::Unmet(format!(
            "{OS} {ARCH} is not a supported compute host"
        )))
    };
    let mut report = DoctorReport {
        schema_version: versions::DOCTOR_REPORT,
        checks: vec![Check::from_result(
            "platform",
            platform,
            "Use a Linux x86-64 compute host. Clients will not require local KVM.",
        )],
    };
    inspect_host(options, &mut report);
    report
}

fn inspect_host(options: &DoctorOptions, report: &mut DoctorReport) {
    if let Some(assets) = &options.guest_assets {
        report.checks.push(Check::from_result(
            "guest_assets",
            preparation::guest_assets(assets)
                .map(|loaded| format!("fingerprint {}", loaded.fingerprint))
                .map_err(failed("guest asset bundle")),
            "Install the guest asset bundle of this Capsid release on every host, and pass its builder.json.",
        ));
    }

    report.checks.push(Check::from_result(
        STORAGE_CHECK,
        storage(options),
        "Select an existing writable storage directory with sufficient free space using --storage-path.",
    ));
    if options.worker {
        inspect_worker(options, report);
    }
}

fn inspect_worker(options: &DoctorOptions, report: &mut DoctorReport) {
    if let Some(socket) = &options.docker_socket {
        inspect_docker(socket, report);
    }

    let mode = capsid_host::runtime_mode().unwrap_or(RuntimeMode::Confined);
    report.checks.push(Check {
        name: "runtime_mode".into(),
        status: CheckStatus::Passed,
        detail: match mode {
            RuntimeMode::Jailed => "jailed: Firecracker's jailer contains each VM".to_owned(),
            RuntimeMode::Confined => "confined: the daemon isn't root, so each VM runs in user namespaces and a unit of the user's systemd manager; run the daemon as root to jail them".to_owned(),
        },
        remedy: None,
    });
    let gvisor = inspect_gvisor(options, mode, report);

    if options.host_runtime {
        report.checks.push(Check::from_result(
            "host_runtime",
            Host::probe()
                .map(|()| {
                    "unprivileged user namespaces are on; host-runtime instances run unisolated, as the daemon's user on the host's network".to_owned()
                })
                .map_err(failed("host runtime")),
            "Allow unprivileged user namespaces: set kernel.unprivileged_userns_clone=1 and kernel.apparmor_restrict_unprivileged_userns=0 where they exist.",
        ));
    }

    if options.edge_shared {
        report.checks.push(Check::from_result(
            "edge_shared",
            capsid_announce::check_tools()
                .and_then(|()| capsid_announce::check_capabilities())
                .map(|()| "bird and keepalived are here, and this process may configure the network".to_owned())
                .map_err(failed("shared addresses")),
            "Install BIRD 2, keepalived, iproute2, nftables, and util-linux, and run the worker as root or with CAP_NET_ADMIN, CAP_NET_RAW, and CAP_NET_BIND_SERVICE.",
        ));
    }

    report.checks.push(Check::from_result(
        "kvm",
        probe_kvm(gvisor),
        "Expose usable /dev/kvm and grant the worker access; a VPS may require nested virtualization. Without it, a host runs sandboxes in gVisor, once runsc is on PATH.",
    ));
    match mode {
        RuntimeMode::Jailed => inspect_jailed(options, report),
        RuntimeMode::Confined => inspect_confined(options, report),
    }

    for binary in ["systemd-run", "mkfs.ext4"] {
        report.checks.push(Check::from_result(
            binary,
            executable(binary).map(|p| p.display().to_string()),
            "Install the host utility, or use the Nix development shell (nix develop).",
        ));
    }

    report.checks.push(Check::from_result(
        "key_directory",
        key_directory(),
        "Mount a tmpfs on /dev/shm; without one the worker keeps no snapshots taken after an application's setup.",
    ));
    report.checks.push(Check::from_result(
        "userfaultfd",
        userfaultfd(mode),
        "Run a kernel with /dev/userfaultfd (Linux 6.1 or later); without it, restores open a plain copy of a checkpoint's memory on disk instead of serving it from the sealed file.",
    ));
}

fn inspect_jailed(options: &DoctorOptions, report: &mut DoctorReport) {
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
            runtime_binary(options, binary),
            "Install a Capsid release, which has Firecracker and the jailer, or put those of the Nix development shell on PATH (nix develop).",
        ));
    }
}

fn inspect_confined(options: &DoctorOptions, report: &mut DoctorReport) {
    report.checks.push(Check::from_result(
        "user_namespaces",
        user_namespaces(),
        "Allow unprivileged user namespaces: set kernel.unprivileged_userns_clone=1 where it exists, and on Ubuntu 24.04 set kernel.apparmor_restrict_unprivileged_userns=0 or give capsid an AppArmor profile with the userns permission.",
    ));
    report.checks.push(Check::from_result(
        "user_systemd",
        Units::find(RuntimeMode::Confined)
            .map(|_| "the user's systemd manager answers and delegates cpu, memory, and pids; when the host goes down, it gives sandboxes less than a minute to fall asleep".to_owned())
            .map_err(failed("user systemd manager")),
        "Log in through a session that starts the user's systemd manager, or enable lingering with loginctl enable-linger, and delegate the cpu controller with a user@.service drop-in setting Delegate=cpu cpuset io memory pids.",
    ));
    report.checks.push(Check::from_result(
        "firecracker",
        runtime_binary(options, "firecracker"),
        "Install a Capsid release, which has Firecracker, or put the one of the Nix development shell on PATH (nix develop).",
    ));
    report.checks.push(Check::from_result(
        "pasta",
        executable("pasta").map(|path| path.display().to_string()),
        "Install passt, which provides pasta, the network uplink of a confined sandbox.",
    ));
}

// A confined VMM runs in a user namespace of its own, and so does a sandbox's
// network.
fn user_namespaces() -> Result<String, ProbeError> {
    Host::probe().map_err(failed("user namespace"))?;
    let limit = fs::read_to_string(MAX_USER_NAMESPACES)
        .map_err(failed(format!("read {MAX_USER_NAMESPACES}")))?;
    Ok(format!(
        "unprivileged user namespaces are on; user.max_user_namespaces is {}",
        limit.trim()
    ))
}

// A restore that finds no opened copy serves its memory from a page server,
// which needs a userfaultfd that the VMM creates.
fn userfaultfd(mode: RuntimeMode) -> Result<String, ProbeError> {
    if !userfault::available(true) {
        return Err(ProbeError::Unmet("/dev/userfaultfd is missing".into()));
    }

    if mode == RuntimeMode::Jailed || userfault::available(false) {
        Ok("/dev/userfaultfd is present, and this host's VMMs may use it".into())
    } else {
        Ok("/dev/userfaultfd is present, but a confined VMM can't open it, so restores open a plain copy; give the user access to /dev/userfaultfd or set vm.unprivileged_userfaultfd=1 to serve them from the sealed file".into())
    }
}

// Keys that seal snapshots after a setup, and that a worker hands its
// supervisors, live only in memory.
fn key_directory() -> Result<String, ProbeError> {
    if !KeyDirectory::memory_backed().map_err(failed(format!("statfs {MEMORY}")))? {
        return Err(ProbeError::Unmet(format!("{MEMORY} is not a tmpfs")));
    }
    Ok(format!("{MEMORY} is a tmpfs"))
}

fn inspect_docker(socket: &Path, report: &mut DoctorReport) {
    let engine = match Engine::connect(socket) {
        Ok(engine) => engine,
        Err(error) => {
            report.checks.push(Check::from_result(
                "docker",
                Err(failed("Docker Engine")(error)),
                DOCKER_REMEDY,
            ));
            return;
        }
    };
    report.checks.push(Check::from_result(
        "docker",
        engine.describe().map_err(failed("Docker Engine")),
        DOCKER_REMEDY,
    ));
}

// Whether gVisor works. It is optional, so a host without `runsc` passes.
fn inspect_gvisor(options: &DoctorOptions, mode: RuntimeMode, report: &mut DoctorReport) -> bool {
    let Some(runsc) = options.runsc.clone().or_else(Gvisor::locate) else {
        return false;
    };
    let release = Gvisor::probe(&runsc, mode)
        .map_err(failed("gVisor"))
        .and_then(|version| gvisor_release(&version, &runsc));
    let works = release.is_ok();
    report
        .checks
        .push(Check::from_result("gvisor", release, GVISOR_REMEDY));
    if works
        && mode == RuntimeMode::Jailed
        && let Some(assets) = &options.guest_assets
    {
        report.checks.push(Check::from_result(
            "gvisor_checkpoints",
            try_saving(&runsc, assets),
            "Install a newer release of gVisor. With this one sandboxes run, but they can't sleep or have checkpoints.",
        ));
    }

    report.checks.push(Check::from_result(
        "memory_maps",
        memory_maps(),
        "Set vm.max_map_count to 1048576, for example in /etc/sysctl.d; gVisor maps the memory of a large model in many pieces.",
    ));
    works
}

fn gvisor_release(version: &str, runsc: &Path) -> Result<String, ProbeError> {
    let runsc = runsc.display();
    if UNSAFE_GVISOR.contains(&version) {
        return Err(ProbeError::Unmet(format!(
            "{runsc} is {version}, in which an image can become root on the host"
        )));
    }

    if version == UNNAMED_GVISOR {
        let Range { start, end } = UNSAFE_GVISOR;
        return Ok(format!(
            "{runsc} doesn't say its release; from {start} until {end}, an image can become root on the host"
        ));
    }
    Ok(format!("{version}; {runsc}"))
}

fn try_saving(runsc: &Path, assets: &Path) -> Result<String, ProbeError> {
    let assets = preparation::guest_assets(assets).map_err(failed("guest asset bundle"))?;
    let trial = env::temp_dir().join(format!("capsid-doctor-{}", process::getpid()));
    gvisor::try_saving(runsc, &assets.agent.path, &trial).map_err(failed("gVisor"))?;
    Ok("saved a sandbox and restored it".to_owned())
}

fn memory_maps() -> Result<String, ProbeError> {
    let value =
        fs::read_to_string(MAX_MAP_COUNT).map_err(failed(format!("read {MAX_MAP_COUNT}")))?;
    let count: u64 = value
        .trim()
        .parse()
        .map_err(failed(format!("parse {MAX_MAP_COUNT}")))?;
    if count < MINIMUM_MAP_COUNT {
        return Err(ProbeError::Unmet(format!(
            "vm.max_map_count is {count}, below {MINIMUM_MAP_COUNT}"
        )));
    }
    Ok(format!("vm.max_map_count is {count}"))
}

fn probe_kvm(gvisor: bool) -> Result<String, ProbeError> {
    let kvm = match kvm_ioctls::Kvm::new() {
        Err(error) if gvisor => {
            return Ok(format!(
                "/dev/kvm doesn't open ({error}), so sandboxes run only in gVisor"
            ));
        }
        opened => opened.map_err(failed("open /dev/kvm"))?,
    };
    let version = kvm.get_api_version();
    if version != KVM_API_VERSION {
        return Err(ProbeError::Unmet(format!(
            "unsupported KVM API version {version}; expected {KVM_API_VERSION}"
        )));
    }

    let vm = kvm.create_vm().map_err(failed("KVM_CREATE_VM"))?;
    drop(vm);
    Ok(format!(
        "KVM API {version}; created and released an empty VM"
    ))
}

fn executable(name: &str) -> Result<PathBuf, ProbeError> {
    find_executable(name)
        .ok_or_else(|| ProbeError::Unmet(format!("{name} is not executable on PATH")))
}

fn output(program: &Path, args: &[&str]) -> Result<String, ProbeError> {
    let mut child = Command::new(program)
        .args(args)
        .env("LC_ALL", "C")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(failed(program.display().to_string()))?;
    let status = match poll_until(OUTPUT_TIMEOUT, OUTPUT_POLL_INTERVAL, || child.try_wait()) {
        Ok(Some(status)) => status,
        result => {
            let _ = child.kill();
            let _ = child.wait();
            return Err(ProbeError::Unmet(format!(
                "{} timed out or failed to wait: {result:?}",
                program.display()
            )));
        }
    };
    if !status.success() {
        return Err(ProbeError::Unmet(format!(
            "{} exited with {status}",
            program.display()
        )));
    }

    let mut text = String::new();
    if let Some(stdout) = child.stdout.take() {
        stdout
            .take(MAX_OUTPUT_BYTES)
            .read_to_string(&mut text)
            .map_err(failed(format!("read {} output", program.display())))?;
    }
    Ok(text.trim().to_owned())
}

fn runtime_binary(options: &DoctorOptions, name: &str) -> Result<String, ProbeError> {
    let directories = &options.release_directories;
    let path = find_executable_in(directories, name)
        .or_else(|| find_executable(name))
        .ok_or_else(|| {
            let searched: Vec<String> = directories
                .iter()
                .map(|directory| directory.display().to_string())
                .collect();
            ProbeError::Unmet(format!(
                "{name} is not executable in {} or on PATH",
                searched.join(", ")
            ))
        })?;
    let bytes = fs::read(&path).map_err(failed(format!("read {}", path.display())))?;
    let elf =
        goblin::elf::Elf::parse(&bytes).map_err(failed(format!("parse {}", path.display())))?;
    if elf.interpreter.is_some() || !elf.libraries.is_empty() {
        return Err(ProbeError::Unmet(format!(
            "{} requires a dynamic loader or shared libraries",
            path.display()
        )));
    }

    let version = output(&path, &["--version"])?;
    let expected_name = if name == "firecracker" {
        "Firecracker"
    } else {
        "Jailer"
    };
    let expected = format!("{expected_name} v{}", firecracker::VERSION);
    if version.lines().next() != Some(expected.as_str()) {
        return Err(ProbeError::Unmet(format!(
            "expected {expected}; got {version:?}"
        )));
    }
    Ok(format!("{expected}; static ELF; {}", path.display()))
}

fn systemd() -> Result<String, ProbeError> {
    let init = fs::read_to_string("/proc/1/comm").map_err(failed("read /proc/1/comm"))?;
    if init.trim() != "systemd" {
        return Err(ProbeError::Unmet(format!(
            "PID 1 is {}, not systemd",
            init.trim()
        )));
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
        return Err(ProbeError::Unmet(
            "system manager returned no version".to_owned(),
        ));
    }
    Ok(format!("system manager accessible, version {version}"))
}

fn cgroups() -> Result<String, ProbeError> {
    let root = Path::new("/sys/fs/cgroup");
    let controllers = fs::read_to_string(root.join("cgroup.controllers"))
        .map_err(failed("read cgroup.controllers"))?;
    for needed in ["cpu", "memory", "pids"] {
        if !controllers.split_whitespace().any(|c| c == needed) {
            return Err(ProbeError::Unmet(format!("missing {needed} controller")));
        }
    }

    let stat = statvfs(root).map_err(failed("statvfs /sys/fs/cgroup"))?;
    if stat.f_flag.contains(StatVfsMountFlags::RDONLY) {
        return Err(ProbeError::Unmet(
            "cgroup v2 hierarchy is read-only".to_owned(),
        ));
    }
    Ok(format!(
        "cgroup v2; available controllers: {}. Run the jailed smoke test to verify delegation",
        controllers.trim()
    ))
}

fn privileges() -> Result<String, ProbeError> {
    let status =
        fs::read_to_string("/proc/self/status").map_err(failed("read /proc/self/status"))?;
    let field = |name: &str| {
        status
            .lines()
            .find_map(|l| l.strip_prefix(name))
            .map(str::trim)
    };
    let caps = effective_capabilities().map_err(failed("read CapEff"))?;
    let required = JAILER_CAPABILITIES
        .iter()
        .fold(0u64, |mask, bit| mask | (1 << bit));
    if !process::geteuid().is_root() || caps & required != required {
        return Err(ProbeError::Unmet(format!(
            "jailer needs root with CHOWN, DAC_OVERRIDE, SETGID, SETUID, SYS_CHROOT, SYS_ADMIN, MKNOD; euid={}, CapEff={caps:x}, NoNewPrivs={}",
            process::geteuid().as_raw(),
            field("NoNewPrivs:").unwrap_or("unknown")
        )));
    }
    Ok("root with required jailer capabilities; namespace operations still require the jailed smoke test".to_owned())
}

fn storage(options: &DoctorOptions) -> Result<String, ProbeError> {
    if !options.storage_path.is_dir() {
        return Err(ProbeError::Unmet(format!(
            "{} is not an existing directory",
            options.storage_path.display()
        )));
    }

    let stat = statvfs(&options.storage_path).map_err(failed(format!(
        "statvfs {}",
        options.storage_path.display()
    )))?;
    if stat.f_flag.contains(StatVfsMountFlags::RDONLY) {
        return Err(ProbeError::Unmet(
            "storage filesystem is read-only".to_owned(),
        ));
    }

    access(&options.storage_path, Access::WRITE_OK | Access::EXEC_OK)
        .map_err(failed("storage directory access"))?;
    let bytes = stat.f_bavail.saturating_mul(stat.f_frsize);
    if bytes < MINIMUM_FREE_BYTES {
        return Err(ProbeError::Unmet(format!(
            "{} GiB available; images need at least {} GiB",
            bytes / GIB,
            MINIMUM_FREE_BYTES / GIB
        )));
    }
    Ok(format!(
        "{}: {bytes} bytes available; no capacity reserved by this check",
        options.storage_path.display()
    ))
}
