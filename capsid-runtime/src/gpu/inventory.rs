use std::{
    fs,
    io::Read as _,
    path::Path,
    process::{Command, Stdio},
    time::Duration,
};

use capsid_host::{find_executable, wait_bounded};
use capsid_model::gpu::Use;

use crate::{Error, Result};

const PROGRAM: &str = "nvidia-smi";

const FIELDS: &str = "index,uuid,pci.bus_id,name,memory.total,driver_version,mig.mode.current,\
    utilization.gpu,memory.used,power.draw,temperature.gpu";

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

    pub used: Option<Use>,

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
    let (known, answer) = ask(&program, &format!("{FIELDS},{RECOVERY_FIELD}"))?;
    let answer = if known {
        answer
    } else {
        let (answered, answer) = ask(&program, FIELDS)?;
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

// Whether the program succeeded, and what it printed.
fn ask(program: &Path, fields: &str) -> Result<(bool, String)> {
    let mut child = Command::new(program)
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
}

// Some GPUs don't measure everything, and a split one has no use of its own.
fn used([busy, memory, power, temperature]: [&str; 4]) -> Option<Use> {
    Some(Use {
        busy_percent: busy.parse().ok()?,
        memory_mib: memory.parse().ok()?,
        watts: power.split('.').next().and_then(|watts| watts.parse().ok()),
        celsius: temperature.parse().ok(),
    })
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
                used: used([next()?, next()?, next()?, next()?]),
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
            "0, GPU-one, 00000000:01:00.0, NVIDIA H100 80GB HBM3, 81559, 580.196.11, Disabled, 37, 1024, 212.55, 61, None\n\
             1, GPU-two, 00000000:02:00.0, NVIDIA H100 80GB HBM3, 81559, 580.196.11, Enabled, [N/A], [N/A], [N/A], 40, Reset\n\
             2, GPU-three, 00000000:03:00.0, NVIDIA L4, 23034, 550.1.2, [N/A], 0, 1, [N/A], 35\n",
        )?;
        assert_eq!(devices.len(), 3);
        assert!(!devices[0].split && devices[0].recovery.is_none());
        assert_eq!(
            devices[0].used,
            Some(Use {
                busy_percent: 37,
                memory_mib: 1024,
                watts: Some(212),
                celsius: Some(61),
            })
        );
        assert!(devices[1].used.is_none());
        assert_eq!(devices[2].used.and_then(|used| used.watts), None);
        assert!(devices[1].split);
        assert_eq!(devices[1].recovery.as_deref(), Some("Reset"));
        assert_eq!(devices[2].memory_mib, 23034);
        assert!(devices[2].recovery.is_none());
        assert_eq!(parse("")?.len(), 0);
        assert!(parse("No devices were found").is_err());
        assert!(
            parse("0, GPU-one, bus, name, [GPU is lost], 1.2.3, Disabled, 0, 0, 0, 0").is_err()
        );
        Ok(())
    }
}
