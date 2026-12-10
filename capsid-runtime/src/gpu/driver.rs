use std::{
    fmt, fs, io,
    path::Path,
    process::{Command, Stdio},
    result,
    str::FromStr,
};

use capsid_core::IgnoreNotFound as _;
use capsid_model::time::UnixMillis;
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

const PARAMETERS: &str = "/proc/driver/nvidia/params";

// Makes the driver hand out GPU memory with what its last user left in it.
const KEEPS_MEMORY: &str = "RMDisableScrubOnFree";

// The oldest versions without a known hole that a sandbox could use, one or
// more for each branch: NVIDIA's security bulletin of December 2026.
const FIXED: [&str; 4] = ["580.196.11", "595.112.13", "620.70.10", "620.73.04"];

// 2026-12-10.
const FIXED_AT: UnixMillis = UnixMillis::from_ms(1_796_860_800_000);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Version {
    numbers: Vec<u32>,

    // As the driver writes it, with its leading zeros.
    text: String,
}

impl Version {
    fn branch(&self) -> u32 {
        self.numbers[0]
    }
}

impl FromStr for Version {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self> {
        let numbers: Vec<u32> = text
            .split('.')
            .map(str::parse)
            .collect::<result::Result<_, _>>()
            .map_err(|error| {
                Error::invalid(format!(
                    "a driver version looks like 580.196.11, not {text}"
                ))
                .with_source(error)
            })?;
        if !(2..=3).contains(&numbers.len()) {
            return Err(Error::invalid(format!(
                "a driver version has two or three numbers, unlike {text}"
            )));
        }
        Ok(Self {
            numbers,
            text: text.to_owned(),
        })
    }
}

impl TryFrom<String> for Version {
    type Error = Error;

    fn try_from(text: String) -> Result<Self> {
        text.parse()
    }
}

impl From<Version> for String {
    fn from(version: Version) -> Self {
        version.text
    }
}

impl fmt::Display for Version {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.text)
    }
}

// The driver versions that a sandbox with code nobody trusts may use.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DriverList {
    pub updated_at: UnixMillis,

    pub fixed: Vec<Version>,
}

impl Default for DriverList {
    fn default() -> Self {
        Self {
            updated_at: FIXED_AT,
            fixed: FIXED
                .iter()
                .filter_map(|version| version.parse().ok())
                .collect(),
        }
    }
}

impl DriverList {
    pub fn read(path: &Path) -> Result<Self> {
        Ok(capsid_host::read_json(path)?)
    }

    // A fix goes into several lines of one branch, so 620.71.02 may lack what
    // 620.70.10 has: a version is fixed if it follows a fixed one in its own
    // line, or the last fixed one of its branch.
    pub fn check(&self, driver: &Version) -> Result<()> {
        let branch = || {
            self.fixed
                .iter()
                .filter(|fixed| fixed.branch() == driver.branch())
        };
        let Some(last) = branch().max() else {
            return Err(Error::unsupported(format!(
                "no version of driver branch {} is known to be safe for sandboxes",
                driver.branch()
            )));
        };
        let line = |version: &Version| version.numbers.get(1).copied();
        if driver >= last || branch().any(|fixed| line(fixed) == line(driver) && driver >= fixed) {
            return Ok(());
        }
        Err(Error::unsupported(format!(
            "driver {driver} has known holes that {last} closes"
        )))
    }
}

// Whether the driver clears GPU memory before another process gets it.
pub fn clears_memory() -> io::Result<bool> {
    let parameters = fs::read_to_string(PARAMETERS)
        .ignore_not_found()?
        .unwrap_or_default();
    Ok(!parameters.contains(KEEPS_MEMORY))
}

// The version whose interface `runsc` uses for this driver. It has to know the
// driver exactly, unless the operator accepted it; then it is the last one
// before it in the same branch.
pub fn gvisor_abi(runsc: &Path, driver: &Version, accepted: bool) -> Result<String> {
    let output = Command::new(runsc)
        .args(["nvproxy", "list-supported-drivers"])
        .stdin(Stdio::null())
        .output()
        .map_err(|error| {
            Error::unsupported("runsc did not list the drivers it supports").with_source(error)
        })?;
    let listed = String::from_utf8_lossy(&output.stdout);
    choose_abi(&listed, driver, accepted)
}

fn choose_abi(listed: &str, driver: &Version, accepted: bool) -> Result<String> {
    let known: Vec<Version> = listed
        .lines()
        .filter_map(|line| line.trim().parse().ok())
        .collect();
    if known.contains(driver) {
        return Ok(driver.to_string());
    }

    known
        .into_iter()
        .filter(|version| accepted && version.branch() == driver.branch() && version < driver)
        .max()
        .map(|version| version.to_string())
        .ok_or_else(|| Error::unsupported(format!("runsc does not support driver {driver}")))
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_driver_is_compared_with_the_fixes_of_its_own_branch() -> Result {
        let list = DriverList::default();
        assert_eq!(list.fixed.len(), FIXED.len());
        for (version, fixed) in [
            ("580.196.11", true),
            ("580.200.01", true),
            ("580.196.07", false),
            ("595.99", false),
            ("615.90.03", false),
            ("620.70.10", true),
            ("620.71.02", false),
            ("620.73.04", true),
            ("620.80", true),
        ] {
            assert_eq!(list.check(&version.parse()?).is_ok(), fixed, "{version}");
        }
        assert!("580".parse::<Version>().is_err());
        assert!("580.x".parse::<Version>().is_err());
        Ok(())
    }

    #[test]
    fn test_runsc_must_know_the_driver_unless_the_operator_accepted_it() -> Result {
        let listed = "580.196.11\n615.51.02\n615.71.09\n620.51.03\n";
        assert_eq!(
            choose_abi(listed, &"580.196.11".parse()?, false)?,
            "580.196.11"
        );
        let newer = "615.90.03".parse()?;
        assert!(choose_abi(listed, &newer, false).is_err());
        assert_eq!(choose_abi(listed, &newer, true)?, "615.71.09");
        assert!(choose_abi(listed, &"550.1.2".parse()?, true).is_err());
        Ok(())
    }
}
