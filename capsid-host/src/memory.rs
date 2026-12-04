use crate::error::{Error, Result};

#[derive(Debug, Clone, Copy)]
pub struct HostMemory {
    pub total_mib: u64,
    pub available_mib: u64,
}

pub fn host_memory() -> Result<HostMemory> {
    let memory = std::fs::read_to_string("/proc/meminfo")?;
    let field = |name: &str| -> Result<u64> {
        memory
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .and_then(|value| value.split_whitespace().next())
            .and_then(|value| value.parse::<u64>().ok())
            .map(|kb| kb / 1024)
            .ok_or_else(|| Error::internal(format!("host memory information has no valid {name}")))
    };
    Ok(HostMemory {
        total_mib: field("MemTotal:")?,
        available_mib: field("MemAvailable:")?,
    })
}
