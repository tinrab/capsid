use std::fs;

use capsid_error::{Error, Result};
use capsid_host::find_executable;

use crate::Uplink;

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
    let capabilities = capsid_host::effective_capabilities()?;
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

    for name in TOOLS {
        if find_executable(name).is_none() {
            return Err(Error::unsupported(format!(
                "{} requires host tool {name}; enter nix develop or install the compute-node tools",
                mode.as_str()
            )));
        }
    }
    Ok(())
}
