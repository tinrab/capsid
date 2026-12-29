use std::{
    env::consts::ARCH,
    fs::{self, OpenOptions},
    io,
    path::Path,
    process::Command,
};

use capsid_error::{Error, Result};
use capsid_model::release;
use rustix::process::geteuid;

use crate::install::layout::{SYSCTL, SYSTEM_PATH};

// The host's tools a daemon runs, and the Debian and Ubuntu package of each.
pub(crate) const TOOLS: [(&str, &str); 9] = [
    ("ip", "iproute2"),
    ("nft", "nftables"),
    ("conntrack", "conntrack"),
    ("nsenter", "util-linux"),
    ("unshare", "util-linux"),
    ("dnsmasq", "dnsmasq-base"),
    ("sysctl", "procps"),
    ("mkfs.ext4", "e2fsprogs"),
    ("systemd-run", "systemd"),
];

pub(crate) const OS_RELEASE: &str = "/etc/os-release";

pub(crate) const SYSTEMD: &str = "/run/systemd/system";

pub(crate) const KVM: &str = "/dev/kvm";

// What runs sandboxes on a host without KVM.
pub(crate) const RUNSC: &str = "runsc";

pub(crate) const NO_ISOLATION: &str = "has neither a working /dev/kvm nor gVisor; turn on virtualization, or nested virtualization for a VM, or install gVisor as https://capsid.rabzelj.com/docs/guides/add-a-runtime#hosts-without-kvm describes";

const IP_FORWARD: &str = "/proc/sys/net/ipv4/ip_forward";

const MAX_MAP_COUNT: &str = "/proc/sys/vm/max_map_count";

// gVisor maps the memory of a large sandbox in many pieces, and the default of
// some distributions is too low for that.
const MAP_COUNT: u64 = 1_048_576;

// What a host must have before anything is installed on it. Only a worker runs
// sandboxes.
pub(crate) fn check_host(worker: bool) -> Result<()> {
    if ARCH != release::ARCHITECTURE {
        return Err(Error::unsupported("Capsid runs on x86-64 hosts only"));
    }

    if !Path::new(SYSTEMD).is_dir() {
        return Err(Error::unsupported(
            "the host doesn't run systemd, which starts Capsid and its VMs",
        ));
    }

    if worker && !has_kvm() && !on_path(RUNSC) {
        return Err(Error::unsupported(format!("the host {NO_ISOLATION}")));
    }
    Ok(())
}

// The device can be there on a host that has no virtualization, and then
// doesn't open.
pub(crate) fn has_kvm() -> bool {
    OpenOptions::new().read(true).write(true).open(KVM).is_ok()
}

pub(crate) fn require_root() -> Result<()> {
    if !geteuid().is_root() {
        return Err(Error::denied("this command runs as root"));
    }
    Ok(())
}

// Installs the packages of the tools the host lacks, on Debian and Ubuntu;
// elsewhere, names them and stops.
pub(crate) fn install_missing() -> Result<Vec<&'static str>> {
    let mut missing: Vec<&str> = TOOLS
        .iter()
        .filter(|(tool, _)| !on_path(tool))
        .map(|(_, package)| *package)
        .collect();
    missing.dedup();
    if missing.is_empty() {
        return Ok(missing);
    }

    if !debian_like(&fs::read_to_string(OS_RELEASE).unwrap_or_default()) {
        return Err(Error::unsupported(format!(
            "install these packages, or your distribution's names for them, then run `capsid install` again: {}",
            missing.join(" ")
        )));
    }

    apt(&["update", "-q"])?;
    let mut install = vec!["install", "-y", "-q", "--no-install-recommends"];
    install.extend(&missing);
    apt(&install)?;
    Ok(missing)
}

fn apt(arguments: &[&str]) -> Result<()> {
    let status = Command::new("apt-get")
        .args(arguments)
        .env("DEBIAN_FRONTEND", "noninteractive")
        .stdout(io::stderr())
        .status()?;
    if !status.success() {
        return Err(Error::internal(format!(
            "apt-get {} exited with {status}",
            arguments.join(" ")
        )));
    }
    Ok(())
}

fn on_path(tool: &str) -> bool {
    SYSTEM_PATH
        .split(':')
        .any(|directory| Path::new(directory).join(tool).is_file())
}

// Whether `/etc/os-release` names Debian or a distribution built on it.
pub(crate) fn debian_like(os_release: &str) -> bool {
    os_release.lines().any(|line| {
        let Some((key, value)) = line.split_once('=') else {
            return false;
        };
        matches!(key, "ID" | "ID_LIKE")
            && value
                .trim_matches('"')
                .split_whitespace()
                .any(|id| matches!(id, "debian" | "ubuntu"))
    })
}

// Sets what sandboxes need of the kernel, now and after a reboot. They reach
// the network through the host, which has to forward their packets.
pub(crate) fn set_sysctls() -> Result<()> {
    let current: u64 = fs::read_to_string(MAX_MAP_COUNT)?
        .trim()
        .parse()
        .map_err(|error| Error::internal("vm.max_map_count is no number").with_source(error))?;
    let map_count = current.max(MAP_COUNT);
    fs::write(
        SYSCTL,
        format!("net.ipv4.ip_forward = 1\nvm.max_map_count = {map_count}\n"),
    )?;
    fs::write(IP_FORWARD, "1\n")?;
    fs::write(MAX_MAP_COUNT, format!("{map_count}\n"))?;
    Ok(())
}
