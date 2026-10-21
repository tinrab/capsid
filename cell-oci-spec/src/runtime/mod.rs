//! Runtime 1.3.0 data. These models do not implement runtime operations.
pub mod features;
mod models;
mod utility;
mod vocabulary;
use crate::{
    Validate, ValidationError,
    validation::{conflict, invalid, missing, version},
};
pub use models::*;
pub use utility::*;
pub use vocabulary::*;

/// Version of the maintained runtime standard.
pub const SPEC_VERSION: &str = "1.3.0";
/// Seccomp notification descriptor name in container-process state.
pub const SECCOMP_FD_NAME: &str = "seccompFd";

/// Target-platform semantics, independent of the machine parsing the document.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TargetPlatform {
    /// Linux namespaces and cgroups.
    Linux,
    /// Windows Server or Hyper-V container.
    Windows,
    /// Solaris zone.
    Solaris,
    /// FreeBSD jail.
    FreeBsd,
    /// z/OS container.
    Zos,
    /// A virtual-machine-based container.
    Vm,
}
/// Lifecycle stage for conditional process requirements.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    /// Configuration at create time.
    Create,
    /// Configuration at process start time.
    Start,
}
impl Root {
    /// Declare a root path without choosing a readonly policy.
    pub fn new(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            readonly: None,
            extensions: Default::default(),
        }
    }
}
impl Process {
    /// Start an editable process definition without credentials or a command.
    pub fn new(cwd: impl Into<String>) -> Self {
        Self {
            cwd: cwd.into(),
            terminal: None,
            console_size: None,
            user: None,
            args: None,
            command_line: None,
            env: None,
            capabilities: None,
            rlimits: None,
            no_new_privileges: None,
            apparmor_profile: None,
            oom_score_adj: None,
            scheduler: None,
            selinux_label: None,
            io_priority: None,
            exec_cpu_affinity: None,
            extensions: Default::default(),
        }
    }
}
impl User {
    /// Set explicit POSIX IDs without selecting defaults or supplementary groups.
    pub fn posix(uid: u32, gid: u32) -> Self {
        Self {
            uid: Some(uid),
            gid: Some(gid),
            ..Self::default()
        }
    }
}
impl Mount {
    /// Declare a destination without selecting a filesystem or mount options.
    pub fn new(destination: impl Into<String>) -> Self {
        Self {
            destination: destination.into(),
            kind: None,
            source: None,
            options: None,
            uid_mappings: None,
            gid_mappings: None,
            extensions: Default::default(),
        }
    }
}
impl VmImage {
    /// Declare an image path using the specification's default format.
    pub fn new(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            format: None,
            extensions: Default::default(),
        }
    }
    /// Resolve an absent or empty format to the specified `raw` default.
    pub fn effective_format(&self) -> &str {
        self.format
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("raw")
    }
}
impl VmKernel {
    /// Declare a kernel without parameters or an initrd.
    pub fn new(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            parameters: None,
            initrd: None,
            extensions: Default::default(),
        }
    }
}
impl Vm {
    /// Declare a VM around its required kernel, without host configuration.
    pub fn new(kernel: VmKernel) -> Self {
        Self {
            kernel,
            hypervisor: None,
            image: None,
            hw_config: None,
            extensions: Default::default(),
        }
    }
}
impl Spec {
    /// Start an editable document without creating a shell or privilege policy.
    #[expect(
        clippy::new_without_default,
        reason = "A template still needs explicit target and lifecycle configuration"
    )]
    pub fn new() -> Self {
        Self {
            version: SPEC_VERSION.into(),
            process: None,
            root: None,
            hostname: None,
            domainname: None,
            mounts: None,
            hooks: None,
            annotations: None,
            linux: None,
            solaris: None,
            windows: None,
            vm: None,
            zos: None,
            freebsd: None,
            extensions: Default::default(),
        }
    }
    /// Apply platform and stage requirements. This never checks the host.
    pub fn validate_for(
        &self,
        platform: TargetPlatform,
        stage: Stage,
    ) -> Result<(), ValidationError> {
        self.validate()?;
        let hyperv = platform == TargetPlatform::Windows
            && self.windows.as_ref().is_some_and(|w| w.hyperv.is_some());
        if hyperv && self.root.is_some() {
            return Err(conflict("Hyper-V configuration must omit root").at("root"));
        }
        if !hyperv && self.root.is_none() {
            return Err(missing("target requires root").at("root"));
        }
        if let Some(root) = &self.root
            && platform == TargetPlatform::Windows
            && (!volume_guid(&root.path) || root.readonly == Some(true))
        {
            return Err(
                invalid("Windows root requires a volume GUID path and cannot be readonly")
                    .at("root"),
            );
        }
        if stage == Stage::Start {
            let process = self
                .process
                .as_ref()
                .ok_or_else(|| missing("start requires process").at("process"))?;
            if platform == TargetPlatform::Windows {
                if process.command_line.as_deref().is_none_or(str::is_empty) {
                    return Err(missing("Windows start requires commandLine")
                        .at("commandLine")
                        .at("process"));
                }
            } else if process
                .args
                .as_ref()
                .is_none_or(|args| args.first().is_none_or(String::is_empty))
            {
                return Err(missing("start requires a nonempty args array")
                    .at("args")
                    .at("process"));
            }
        }
        if let Some(process) = &self.process {
            target_absolute(&process.cwd, platform).map_err(|e| e.at("cwd").at("process"))?;
        }
        if platform != TargetPlatform::Windows
            && let Some(process) = &self.process
        {
            let user = process.user.as_ref().ok_or_else(|| {
                missing("POSIX process requires user")
                    .at("user")
                    .at("process")
            })?;
            if user.uid.is_none() || user.gid.is_none() {
                return Err(missing("POSIX user requires uid and gid")
                    .at("user")
                    .at("process"));
            }
        }
        if let Some(mounts) = &self.mounts {
            for (index, mount) in mounts.iter().enumerate() {
                target_absolute(&mount.destination, platform)
                    .map_err(|e| e.at("destination").at(index.to_string()).at("mounts"))?;
            }
        }
        Ok(())
    }
}
impl State {
    /// Apply the target-specific PID requirement, retaining extension statuses.
    pub fn validate_for(&self, platform: TargetPlatform) -> Result<(), ValidationError> {
        self.validate()?;
        target_absolute(&self.bundle, platform).map_err(|e| e.at("bundle"))?;
        if platform == TargetPlatform::Linux
            && matches!(self.status.as_str(), "created" | "running")
            && self.pid.is_none_or(|pid| pid <= 0)
        {
            return Err(
                missing("created and running Linux states require a positive PID").at("pid"),
            );
        }
        Ok(())
    }
}
fn windows_absolute(path: &str) -> bool {
    let bytes = path.as_bytes();
    !path.contains('\0')
        && (path.starts_with("\\\\")
            || bytes.len() >= 3
                && bytes[0].is_ascii_alphabetic()
                && bytes[1] == b':'
                && matches!(bytes[2], b'\\' | b'/'))
}
fn volume_guid(path: &str) -> bool {
    let Some(guid) = path
        .strip_prefix("\\\\?\\Volume{")
        .and_then(|s| s.strip_suffix("}\\"))
    else {
        return false;
    };
    let parts: Vec<_> = guid.split('-').collect();
    parts.len() == 5
        && parts
            .iter()
            .zip([8, 4, 4, 4, 12])
            .all(|(part, len)| part.len() == len && part.bytes().all(|c| c.is_ascii_hexdigit()))
}
fn target_absolute(path: &str, platform: TargetPlatform) -> Result<(), ValidationError> {
    let absolute = if platform == TargetPlatform::Windows {
        windows_absolute(path)
    } else {
        path.starts_with('/') && !path.contains('\0')
    };
    if !absolute {
        return Err(invalid("expected an absolute path for the target platform"));
    }
    Ok(())
}
fn path_valid(path: &str) -> Result<(), ValidationError> {
    if path.is_empty() || path.contains('\0') {
        return Err(invalid("expected a nonempty path without NUL"));
    }
    Ok(())
}
fn validate_spec(value: &Spec) -> Result<(), ValidationError> {
    version(&value.version).map_err(|e| e.at("ociVersion"))
}
fn validate_state(value: &State) -> Result<(), ValidationError> {
    version(&value.version).map_err(|e| e.at("ociVersion"))?;
    crate::validation::identifier(&value.id).map_err(|e| e.at("id"))?;
    path_valid(&value.bundle).map_err(|e| e.at("bundle"))?;
    if value.pid.is_some_and(|pid| pid <= 0) {
        return Err(invalid("PID must be positive when supplied").at("pid"));
    }
    Ok(())
}
fn validate_mount(value: &Mount) -> Result<(), ValidationError> {
    path_valid(&value.destination).map_err(|e| e.at("destination"))?;
    if value.uid_mappings.is_some() != value.gid_mappings.is_some() {
        return Err(
            conflict("uidMappings and gidMappings must be supplied together").at("uidMappings"),
        );
    }
    if let Some(mappings) = &value.uid_mappings {
        mappings_valid(mappings).map_err(|e| e.at("uidMappings"))?;
    }
    if let Some(mappings) = &value.gid_mappings {
        mappings_valid(mappings).map_err(|e| e.at("gidMappings"))?;
    }
    Ok(())
}
fn validate_root(value: &Root) -> Result<(), ValidationError> {
    path_valid(&value.path).map_err(|e| e.at("path"))
}
fn validate_hook(value: &Hook) -> Result<(), ValidationError> {
    target_absolute(&value.path, TargetPlatform::Linux).map_err(|e| e.at("path"))?;
    if value.timeout.is_some_and(|n| n <= 0) {
        return Err(invalid("hook timeout must be positive").at("timeout"));
    }
    Ok(())
}
fn validate_process(value: &Process) -> Result<(), ValidationError> {
    path_valid(&value.cwd).map_err(|e| e.at("cwd"))?;
    if value
        .oom_score_adj
        .is_some_and(|n| !(-1000..=1000).contains(&n))
    {
        return Err(invalid("oomScoreAdj must be between -1000 and 1000").at("oomScoreAdj"));
    }
    if let Some(env) = &value.env {
        for (index, value) in env.iter().enumerate() {
            if value.contains('\0') || value.split_once('=').is_none_or(|(key, _)| key.is_empty()) {
                return Err(invalid("expected an environment assignment")
                    .at(index.to_string())
                    .at("env"));
            }
        }
    }
    if value
        .args
        .as_ref()
        .is_some_and(|args| args.iter().any(|arg| arg.contains('\0')))
    {
        return Err(invalid("process arguments cannot contain NUL").at("args"));
    }
    Ok(())
}
fn cpu_list(value: &str, empty: bool) -> Result<(), ValidationError> {
    if value.is_empty() {
        return if empty {
            Ok(())
        } else {
            Err(invalid("empty CPU list"))
        };
    }
    for range in value.split(',') {
        let number = |s: &str| -> Result<u32, ValidationError> {
            if s.is_empty() || !s.bytes().all(|c| c.is_ascii_digit()) {
                return Err(invalid("invalid CPU list"));
            }
            s.parse().map_err(|_| invalid("CPU index exceeds uint32"))
        };
        if let Some((start, end)) = range.split_once('-') {
            if number(start)? > number(end)? {
                return Err(invalid("CPU range is reversed"));
            }
        } else {
            number(range)?;
        }
    }
    Ok(())
}
fn validate_exec_cpu_affinity(value: &ExecCpuAffinity) -> Result<(), ValidationError> {
    if let Some(initial) = &value.initial {
        cpu_list(initial, false).map_err(|e| e.at("initial"))?;
    }
    if let Some(final_affinity) = &value.final_affinity {
        cpu_list(final_affinity, true).map_err(|e| e.at("final"))?;
    }
    Ok(())
}
fn mappings_valid(mappings: &[LinuxIdMapping]) -> Result<(), ValidationError> {
    for host in [false, true] {
        let mut ranges: Vec<_> = mappings
            .iter()
            .map(|m| {
                let start = u64::from(if host { m.host_id } else { m.container_id });
                (start, start + u64::from(m.size))
            })
            .collect();
        ranges.sort_unstable();
        if ranges.windows(2).any(|pair| pair[0].1 > pair[1].0) {
            return Err(conflict("ID mapping ranges overlap"));
        }
    }
    Ok(())
}
fn validate_linux(value: &Linux) -> Result<(), ValidationError> {
    if let Some(namespaces) = &value.namespaces {
        let mut seen = std::collections::BTreeSet::new();
        for (index, namespace) in namespaces.iter().enumerate() {
            if !seen.insert(namespace.kind.as_str()) {
                return Err(conflict("duplicate namespace type")
                    .at(index.to_string())
                    .at("namespaces"));
            }
        }
    }
    if let Some(mappings) = &value.uid_mappings {
        mappings_valid(mappings).map_err(|e| e.at("uidMappings"))?;
    }
    if let Some(mappings) = &value.gid_mappings {
        mappings_valid(mappings).map_err(|e| e.at("gidMappings"))?;
    }
    Ok(())
}
fn validate_linux_id_mapping(value: &LinuxIdMapping) -> Result<(), ValidationError> {
    if value.size == 0
        || u64::from(value.host_id) + u64::from(value.size) > 1u64 << 32
        || u64::from(value.container_id) + u64::from(value.size) > 1u64 << 32
    {
        return Err(invalid("ID mapping size is zero or exceeds uint32 range").at("size"));
    }
    Ok(())
}
fn validate_linux_namespace(value: &LinuxNamespace) -> Result<(), ValidationError> {
    if let Some(path) = &value.path {
        target_absolute(path, TargetPlatform::Linux).map_err(|e| e.at("path"))?;
    }
    Ok(())
}
fn validate_linux_resources(value: &LinuxResources) -> Result<(), ValidationError> {
    if value.unified.as_ref().is_some_and(|map| {
        map.keys()
            .any(|key| key.is_empty() || key.contains('/') || key == "." || key == "..")
    }) {
        return Err(invalid("unified cgroup keys must be filenames").at("unified"));
    }
    Ok(())
}
fn validate_linux_memory(value: &LinuxMemory) -> Result<(), ValidationError> {
    if value.swappiness.is_some_and(|n| n > 100) {
        return Err(invalid("swappiness exceeds 100").at("swappiness"));
    }
    Ok(())
}
fn validate_linux_cpu(value: &LinuxCpu) -> Result<(), ValidationError> {
    if let Some(cpus) = &value.cpus {
        cpu_list(cpus, true).map_err(|e| e.at("cpus"))?;
    }
    if let Some(mems) = &value.mems {
        cpu_list(mems, true).map_err(|e| e.at("mems"))?;
    }
    Ok(())
} // <= 0 means unlimited in 1.3.
fn validate_linux_device(value: &LinuxDevice) -> Result<(), ValidationError> {
    target_absolute(&value.path, TargetPlatform::Linux).map_err(|e| e.at("path"))?;
    if !matches!(value.kind.as_str(), "b" | "c" | "u" | "p") {
        return Err(invalid("invalid Linux device type").at("type"));
    }
    if value.kind.as_str() != "p"
        && (value.major.is_none_or(|n| n < 0) || value.minor.is_none_or(|n| n < 0))
    {
        return Err(invalid(
            "block and character devices require nonnegative numbers",
        ));
    }
    Ok(())
}
fn validate_linux_device_cgroup(value: &LinuxDeviceCgroup) -> Result<(), ValidationError> {
    if value
        .kind
        .as_ref()
        .is_some_and(|kind| !matches!(kind.as_str(), "a" | "b" | "c"))
    {
        return Err(invalid("invalid cgroup device type").at("type"));
    }
    if value
        .access
        .as_ref()
        .is_some_and(|s| !s.bytes().all(|c| b"rwm".contains(&c)))
    {
        return Err(invalid("invalid device access mask").at("access"));
    }
    Ok(())
}
fn validate_linux_seccomp(value: &LinuxSeccomp) -> Result<(), ValidationError> {
    if let Some(path) = &value.listener_path {
        target_absolute(path, TargetPlatform::Linux).map_err(|e| e.at("listenerPath"))?;
    }
    if value.default_errno_ret.is_some()
        && !matches!(
            value.default_action.as_str(),
            "SCMP_ACT_ERRNO" | "SCMP_ACT_TRACE"
        )
    {
        return Err(conflict("default action does not accept errno").at("defaultErrnoRet"));
    }
    Ok(())
}
fn validate_linux_seccomp_arg(value: &LinuxSeccompArg) -> Result<(), ValidationError> {
    if value.index > 5 {
        return Err(invalid("seccomp argument index exceeds 5").at("index"));
    }
    Ok(())
}
fn validate_linux_io_priority(value: &LinuxIoPriority) -> Result<(), ValidationError> {
    if !(0..=7).contains(&value.priority) {
        return Err(invalid("I/O priority is outside 0 through 7").at("priority"));
    }
    Ok(())
}
fn validate_vm_hypervisor(value: &VmHypervisor) -> Result<(), ValidationError> {
    target_absolute(&value.path, TargetPlatform::Vm).map_err(|e| e.at("path"))
}
fn validate_vm_kernel(value: &VmKernel) -> Result<(), ValidationError> {
    target_absolute(&value.path, TargetPlatform::Vm).map_err(|e| e.at("path"))?;
    if let Some(path) = &value.initrd {
        target_absolute(path, TargetPlatform::Vm).map_err(|e| e.at("initrd"))?;
    }
    Ok(())
}
fn validate_vm_image(value: &VmImage) -> Result<(), ValidationError> {
    target_absolute(&value.path, TargetPlatform::Vm).map_err(|e| e.at("path"))
}
fn validate_free_bsd_device(value: &FreeBSDDevice) -> Result<(), ValidationError> {
    path_valid(&value.path).map_err(|e| e.at("path"))?;
    if value.path.starts_with('/') || value.path.split('/').any(|part| part == "..") {
        return Err(invalid("FreeBSD device path must be relative to /dev").at("path"));
    }
    Ok(())
}
fn validate_free_bsd_jail(value: &FreeBSDJail) -> Result<(), ValidationError> {
    for (field, setting) in [("host", &value.host), ("vnet", &value.vnet)] {
        if setting
            .as_ref()
            .is_some_and(|setting| !matches!(setting.as_str(), "new" | "inherit"))
        {
            return Err(invalid("expected new or inherit").at(field));
        }
    }
    for (field, setting) in [("ip4", &value.ip4), ("ip6", &value.ip6)] {
        if setting
            .as_ref()
            .is_some_and(|setting| !matches!(setting.as_str(), "disable" | "inherit"))
        {
            return Err(invalid("expected disable or inherit").at(field));
        }
    }
    if value.enforce_statfs.is_some_and(|n| !(0..=2).contains(&n)) {
        return Err(invalid("enforceStatfs must be 0, 1 or 2").at("enforceStatfs"));
    }
    Ok(())
}
fn validate_linux_weight_device(value: &LinuxWeightDevice) -> Result<(), ValidationError> {
    if value.weight.is_none() && value.leaf_weight.is_none() {
        return Err(missing("device requires weight or leafWeight"));
    }
    Ok(())
}
fn validate_linux_throttle_device(value: &LinuxThrottleDevice) -> Result<(), ValidationError> {
    if value.major < 0 || value.minor < 0 {
        return Err(invalid("device numbers must be nonnegative"));
    }
    Ok(())
}
fn validate_linux_hugepage_limit(value: &LinuxHugepageLimit) -> Result<(), ValidationError> {
    crate::validation::identifier(&value.page_size).map_err(|e| e.at("pageSize"))
}
fn validate_linux_memory_policy(value: &LinuxMemoryPolicy) -> Result<(), ValidationError> {
    let nodes = value.nodes.as_deref().unwrap_or("");
    match value.mode.as_str() {
        "MPOL_DEFAULT" | "MPOL_LOCAL" if !nodes.is_empty() => {
            Err(conflict("this memory policy requires no nodes").at("nodes"))
        }
        "MPOL_BIND" | "MPOL_INTERLEAVE" => cpu_list(nodes, false).map_err(|e| e.at("nodes")),
        _ => cpu_list(nodes, true).map_err(|e| e.at("nodes")),
    }
}
fn validate_linux_syscall(value: &LinuxSyscall) -> Result<(), ValidationError> {
    if value.errno_ret.is_some()
        && !matches!(value.action.as_str(), "SCMP_ACT_ERRNO" | "SCMP_ACT_TRACE")
    {
        return Err(conflict("syscall action does not accept errno").at("errnoRet"));
    }
    Ok(())
}
fn validate_windows_device(value: &WindowsDevice) -> Result<(), ValidationError> {
    if value.id_type != "class" {
        return Err(invalid("Windows idType must be class").at("idType"));
    }
    Ok(())
}
fn validate_posix_rlimit(value: &PosixRlimit) -> Result<(), ValidationError> {
    let name = value.kind.as_str();
    if !name.starts_with("RLIMIT_")
        || name.len() == 7
        || !name[7..].bytes().all(|c| c.is_ascii_uppercase())
    {
        return Err(invalid("expected an RLIMIT name").at("type"));
    }
    if value.soft > value.hard {
        return Err(invalid("soft resource limit exceeds hard limit").at("soft"));
    }
    Ok(())
}
