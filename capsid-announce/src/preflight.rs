use capsid_error::{Error, Result};
use capsid_host::find_executable;

const TOOLS: [&str; 6] = ["ip", "nft", "setpriv", "bird", "birdc", "keepalived"];

const CAPABILITIES: [(&str, u32); 3] = [
    ("CAP_NET_BIND_SERVICE", 10),
    ("CAP_NET_ADMIN", 12),
    ("CAP_NET_RAW", 13),
];

pub fn check_tools() -> Result<()> {
    let missing: Vec<_> = TOOLS
        .into_iter()
        .filter(|tool| find_executable(tool).is_none())
        .collect();
    if !missing.is_empty() {
        return Err(Error::conflict(format!(
            "shared addresses need {}",
            missing.join(", ")
        )));
    }
    Ok(())
}

pub fn check_capabilities() -> Result<()> {
    let held = capsid_host::effective_capabilities()?;
    let missing: Vec<_> = CAPABILITIES
        .into_iter()
        .filter(|(_, bit)| held & (1 << bit) == 0)
        .map(|(name, _)| name)
        .collect();
    if !missing.is_empty() {
        return Err(Error::denied(format!(
            "shared addresses need {} in the daemon's network namespace",
            missing.join(", ")
        )));
    }
    Ok(())
}
