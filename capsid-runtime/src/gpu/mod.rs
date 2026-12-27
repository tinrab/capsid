mod driver;
mod inventory;
mod libraries;

use capsid_model::{Runtime, gpu::Gpu};
use serde::{Deserialize, Serialize};

pub(crate) use self::libraries::{DENOISER, GUEST_DENOISER, GUEST_LIBRARIES, install};
pub use self::{
    driver::{DriverList, Version, clears_memory, gvisor_abi},
    inventory::{Device, parse, query},
};

pub const DEFAULT_HEADROOM_PERCENT: u8 = 25;

// Docker tells the dynamic linker of a container where the libraries are.
pub fn library_path(runtime: Runtime) -> Option<&'static str> {
    (runtime == Runtime::Gvisor).then_some(GUEST_LIBRARIES)
}

// What an operator decided about this host's GPUs.
#[derive(Debug, Clone)]
pub struct Options {
    pub drivers: DriverList,

    // A driver that sandboxes may use although the list or `runsc` lacks it.
    pub accepted: Option<Version>,

    // The part of the host's CPUs and memory that is left to work with a GPU.
    pub headroom_percent: u8,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            drivers: DriverList::default(),
            accepted: None,
            headroom_percent: DEFAULT_HEADROOM_PERCENT,
        }
    }
}

// The GPUs that one attempt was given, with what its runtime needs to pass
// them on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Assignment {
    pub devices: Vec<Assigned>,

    pub driver: String,

    // The version whose interface `runsc` uses to talk to the driver.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abi: Option<String>,
}

impl Assignment {
    pub fn uuids(&self) -> String {
        self.devices
            .iter()
            .map(|device| device.uuid.as_str())
            .collect::<Vec<_>>()
            .join(",")
    }
}

// A pretended GPU has neither a device node nor a CDI name, and no runtime
// passes it on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Assigned {
    pub uuid: String,

    // The number in `/dev/nvidia0`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minor: Option<u32>,

    // The name by which Docker knows it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cdi: Option<String>,
}

// A GPU as the worker reports it, with how its runtimes reach it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Found {
    pub gpu: Gpu,

    pub assigned: Assigned,

    pub abi: Option<String>,
}
