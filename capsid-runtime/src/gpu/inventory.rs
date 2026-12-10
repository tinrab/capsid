use std::{
    fs,
    io::Read as _,
    path::Path,
    process::{Command, Stdio},
    time::Duration,
};

use capsid_host::{find_executable, wait_bounded};

use crate::{Error, Result};

const PROGRAM: &str = "nvidia-smi";

const FIELDS: &str = "index,uuid,pci.bus_id,name,memory.total,driver_version,mig.mode.current";

// Drivers before R565 don't know it.
const RECOVERY_FIELD: &str = "gpu_recovery_action";

// The driver takes seconds to wake a GPU that nothing uses.
const QUERY_TIMEOUT: Duration = Duration::from_secs(20);

const PROC_GPUS: &str = "/proc/driver/nvidia/gpus";

const MINOR: &str = "Device Minor:";

// The actions that leave a GPU as it is.
const HEALTHY: [&str; 4] = ["", "None", "N/A", "[N/A]"];

// One GPU as the driver describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Device {
    pub index: u32,

    pub uuid: String,

    pub bus: String,

    pub product: String,

    pub memory_mib: u64,

    pub driver: String,

    // Whether it is split into parts, which no runtime here hands out.
    pub split: bool,

    // What the driver wants done before the GPU is used again.
    pub recovery: Option<String>,
}

impl Device {
    // The number of its device node, which differs from its index when a GPU
    // before it is missing.
    pub fn minor(&self) -> Option<u32> {
        // The driver names a directory for the bus with a shorter domain than
        // `nvidia-smi` prints.
        let short = self.bus.to_ascii_lowercase();
        let short = short
            .strip_prefix("0000")
            .filter(|rest| rest.find(':') == Some(4))
            .unwrap_or(&short);
        let text = fs::read_to_string(Path::new(PROC_GPUS).join(short).join("information")).ok()?;
        text.lines()
            .find_map(|line| line.strip_prefix(MINOR))?
            .trim()
            .parse()
            .ok()
    }
}

// Asks the driver for its GPUs. It runs as a process of its own, since a failing
// GPU can hang whoever asks; a host without the program has none.
pub fn query() -> Result<Vec<Device>> {
    let Some(program) = find_executable(PROGRAM) else {
        return Ok(Vec::new());
    };
    let ask = |fields: &str| -> Result<(bool, String)> {
        let mut child = Command::new(&program)
            .arg(format!("--query-gpu={fields}"))
            .arg("--format=csv,noheader,nounits")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        // The answer is far smaller than a pipe holds.
        let status = wait_bounded(&mut child, QUERY_TIMEOUT)?.ok_or_else(|| {
            Error::busy(format!(
                "{PROGRAM} did not answer within {} seconds",
                QUERY_TIMEOUT.as_secs()
            ))
        })?;
        let mut answer = String::new();
        if let Some(mut output) = child.stdout.take() {
            output.read_to_string(&mut answer)?;
        }
        Ok((status.success(), answer))
    };
    let (known, answer) = ask(&format!("{FIELDS},{RECOVERY_FIELD}"))?;
    let answer = if known {
        answer
    } else {
        let (answered, answer) = ask(FIELDS)?;
        if !answered {
            return Err(Error::busy(format!(
                "{PROGRAM} failed: {}",
                answer.lines().next().unwrap_or("it said nothing")
            )));
        }
        answer
    };
    parse(&answer)
}

pub fn parse(answer: &str) -> Result<Vec<Device>> {
    answer
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            let invalid = || Error::internal(format!("{PROGRAM} printed an unknown line: {line}"));
            let mut fields = line.split(',').map(str::trim);
            let mut next = || fields.next().ok_or_else(invalid);
            let device = Device {
                index: next()?.parse().ok().ok_or_else(invalid)?,
                uuid: next()?.to_owned(),
                bus: next()?.to_owned(),
                product: next()?.to_owned(),
                memory_mib: next()?.parse().ok().ok_or_else(invalid)?,
                driver: next()?.to_owned(),
                split: next()? == "Enabled",
                recovery: fields
                    .next()
                    .filter(|action| !HEALTHY.contains(action))
                    .map(str::to_owned),
            };
            if device.uuid.is_empty() || device.driver.is_empty() {
                return Err(invalid());
            }
            Ok(device)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_the_drivers_answer_is_read_with_and_without_a_recovery_action() -> Result {
        let devices = parse(
            "0, GPU-one, 00000000:01:00.0, NVIDIA H100 80GB HBM3, 81559, 580.196.11, Disabled, None\n\
             1, GPU-two, 00000000:02:00.0, NVIDIA H100 80GB HBM3, 81559, 580.196.11, Enabled, Reset\n\
             2, GPU-three, 00000000:03:00.0, NVIDIA L4, 23034, 550.1.2, [N/A]\n",
        )?;
        assert_eq!(devices.len(), 3);
        assert!(!devices[0].split && devices[0].recovery.is_none());
        assert!(devices[1].split);
        assert_eq!(devices[1].recovery.as_deref(), Some("Reset"));
        assert_eq!(devices[2].memory_mib, 23034);
        assert!(devices[2].recovery.is_none());
        assert!(parse("")?.is_empty());
        assert!(parse("No devices were found").is_err());
        assert!(parse("0, GPU-one, bus, name, [GPU is lost], 1.2.3, Disabled").is_err());
        Ok(())
    }
}
