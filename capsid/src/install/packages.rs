use std::{env::consts::ARCH, fs, io, path::Path, process::Command};

use capsid_error::{Error, Result};
use capsid_model::release;
use rustix::process::geteuid;

use crate::install::layout::{FORWARDING, SYSTEM_PATH};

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

const IP_FORWARD: &str = "/proc/sys/net/ipv4/ip_forward";

// What a host must have before anything is installed on it.
pub(crate) fn check_host() -> Result<()> {
    if ARCH != release::ARCHITECTURE {
        return Err(Error::unsupported("Capsid runs on x86-64 hosts only"));
    }

    if !Path::new(SYSTEMD).is_dir() {
        return Err(Error::unsupported(
            "the host doesn't run systemd, which starts Capsid and its VMs",
        ));
    }

    if !Path::new(KVM).try_exists()? {
        return Err(Error::unsupported(
            "the host has no /dev/kvm; turn on virtualization, or nested virtualization for a VM",
        ));
    }
    Ok(())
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

// VMs reach the network through the host, which has to forward their packets,
// now and after a reboot.
pub(crate) fn forward_ipv4() -> Result<()> {
    fs::write(FORWARDING, "net.ipv4.ip_forward = 1\n")?;
    fs::write(IP_FORWARD, "1\n")?;
    Ok(())
}
