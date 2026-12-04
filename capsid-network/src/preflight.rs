use std::{fs, os::unix::fs::MetadataExt};

use capsid_error::{Error, Result};

use super::Uplink;

const CAP_NET_ADMIN: u32 = 12;
const CAP_SYS_ADMIN: u32 = 21;

const TOOLS: [&str; 7] = [
    "ip",
    "nft",
    "conntrack",
    "nsenter",
    "unshare",
    "dnsmasq",
    "sysctl",
];

#[derive(Clone, Copy)]
pub(crate) enum Mode {
    Egress,
    Private,
}

impl Mode {
    pub(crate) fn of(uplink: &Uplink) -> Self {
        if uplink.exists() {
            Self::Egress
        } else {
            Self::Private
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Egress => "public egress",
            Self::Private => "private networking",
        }
    }
}

pub fn preflight() -> Result<()> {
    require(Mode::Egress)
}

pub fn preflight_private() -> Result<()> {
    require(Mode::Private)
}

pub(crate) fn require(mode: Mode) -> Result<()> {
    let status = fs::read_to_string("/proc/self/status")?;
    let capabilities = status
        .lines()
        .find_map(|line| line.strip_prefix("CapEff:\t"))
        .and_then(|value| u64::from_str_radix(value, 16).ok())
        .unwrap_or(0);
    let needed = (1 << CAP_NET_ADMIN) | (1 << CAP_SYS_ADMIN);
    if capabilities & needed != needed {
        let advice = match mode {
            Mode::Egress => "; use --egress none for isolated execution",
            Mode::Private => "",
        };
        return Err(Error::unsupported(format!(
            "{} requires CAP_NET_ADMIN and CAP_SYS_ADMIN on the compute node{advice}",
            mode.as_str()
        )));
    }

    if matches!(mode, Mode::Egress)
        && fs::read_to_string("/proc/sys/net/ipv4/ip_forward")?.trim() != "1"
    {
        return Err(Error::unsupported(
            "public egress requires node IPv4 forwarding to be enabled",
        ));
    }

    let path = std::env::var_os("PATH").unwrap_or_default();
    for name in TOOLS {
        let installed = std::env::split_paths(&path).any(|directory| {
            fs::metadata(directory.join(name))
                .is_ok_and(|metadata| metadata.is_file() && metadata.mode() & 0o111 != 0)
        });
        if !installed {
            return Err(Error::unsupported(format!(
                "{} requires host tool {name}; enter nix develop or install the compute-node tools",
                mode.as_str()
            )));
        }
    }
    Ok(())
}
