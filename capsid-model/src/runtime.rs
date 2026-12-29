use capsid_core::{
    named_enum, range,
    units::{MIB, MIB_PER_TIB},
};
use serde::{Deserialize, Serialize};

use crate::{
    EgressPolicy, PublishedPort, Validate, dataset,
    error::{Error, Result},
    gpu,
};

named_enum! {
    #[derive(
        Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
    )]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Runtime {
        #[default]
        Firecracker = "firecracker",
        Gvisor = "gvisor",
        Docker = "docker",
        Host = "host",
    }
}

capsid_core::sql_text!(Runtime);

// What a launch or an instance asks of its runtime.
pub(crate) struct Demand<'a> {
    pub(crate) egress: EgressPolicy,

    pub(crate) private_network: bool,

    pub(crate) volumes: bool,

    pub(crate) workspaces: bool,

    pub(crate) datasets: &'a [dataset::Mount],

    pub(crate) containers: bool,

    pub(crate) vcpus: u8,

    pub(crate) gpus: bool,

    pub(crate) shared_memory: bool,

    pub(crate) published_ports: &'a [PublishedPort],
}

impl Runtime {
    // Whether it can write down the memory of a sandbox and go on from that, which
    // sleep, checkpoints, and forks take.
    pub fn saves(self) -> bool {
        match self {
            Self::Firecracker | Self::Gvisor => true,
            Self::Docker | Self::Host => false,
        }
    }

    pub(crate) fn check(self, demand: &Demand<'_>) -> Result<()> {
        let missing = match self {
            Self::Host => return validate_host(demand),
            Self::Firecracker if demand.gpus => Some("gpus"),
            Self::Firecracker if demand.vcpus > MAX_VM_VCPUS => {
                return Err(Error::unsupported(format!(
                    "a VM has at most {MAX_VM_VCPUS} vCPUs; the gvisor runtime takes more"
                )));
            }
            Self::Firecracker if demand.shared_memory => {
                return Err(Error::unsupported(
                    "a VM's /dev/shm takes up to half of its memory; shm_mib is for containers",
                ));
            }
            Self::Docker if demand.datasets.iter().any(dataset::Mount::writes) => {
                return Err(Error::unsupported(
                    "the docker runtime does not write new versions of datasets; the firecracker and gvisor runtimes do",
                ));
            }
            Self::Docker if demand.containers => {
                return Err(Error::unsupported(
                    "the docker runtime does not run containers in a sandbox; the firecracker and gvisor runtimes do",
                ));
            }
            Self::Gvisor | Self::Docker if demand.workspaces => Some("workspaces"),
            Self::Firecracker | Self::Gvisor | Self::Docker => None,
        };
        match missing {
            Some(feature) => Err(Error::unsupported(format!(
                "the {self} runtime does not support {feature} yet"
            ))),
            None => Ok(()),
        }
    }
}

// The host runtime isolates nothing: the instance shares the host's network
// and runs as the daemon's user, so it takes only what needs no isolation.
fn validate_host(demand: &Demand<'_>) -> Result<()> {
    let refused = |reason: &str| Err(Error::unsupported(format!("the host runtime {reason}")));
    if demand.egress != EgressPolicy::Public {
        return refused(
            "shares the host's network and cannot enforce an egress policy; use public egress",
        );
    }

    if demand.private_network {
        return refused("shares the host's network and cannot join a private network");
    }

    if demand.volumes {
        return refused("has no block devices for volumes");
    }

    if demand.workspaces {
        return refused("does not mount workspaces");
    }

    if !demand.datasets.is_empty() {
        return refused("does not mount datasets");
    }

    if demand.containers {
        return refused("does not run containers in a sandbox");
    }

    if demand.gpus {
        return refused("does not assign GPUs");
    }

    if demand.shared_memory {
        return refused("does not limit /dev/shm");
    }

    if let Some(port) = demand
        .published_ports
        .iter()
        .find(|port| port.host_port != port.guest_port)
    {
        return refused(&format!(
            "shares the host's network, so a published port is the same on both sides; \
             {} cannot become {}",
            port.guest_port, port.host_port
        ));
    }
    Ok(())
}

// How a host contains its Firecracker VMs: through Firecracker's jailer when
// the daemon is root, or with what an ordinary user may use otherwise.
named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum RuntimeMode {
        Jailed = "jailed",
        Confined = "confined",
    }
}

pub const ARCHITECTURE: &str = "x86_64";

pub const OPERATING_SYSTEM: &str = "linux";

// The bounds that keep a size readable; workers and profiles set the real ones.
pub(crate) const MAX_VCPUS: u8 = u8::MAX;

const MAX_VM_VCPUS: u8 = 32;

pub(crate) const MIN_MEMORY_MIB: u32 = 128;

pub(crate) const MAX_MEMORY_MIB: u32 = 16 * MIB_PER_TIB;

pub(crate) const MIN_WRITABLE_MIB: u32 = 32;

pub(crate) const MAX_WRITABLE_MIB: u32 = 16 * MIB_PER_TIB;

const DEFAULT_SHM_MIB: u32 = 64;

const GPU_SHM_MIB: u32 = 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct Resources {
    pub vcpus: u8,

    pub memory_mib: u32,

    // What it has for sure on a worker that promises its memory more than
    // once; all of it by default.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_reserve_mib: Option<u32>,

    pub writable_mib: u32,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpu: Option<gpu::Request>,

    // The size of a container's /dev/shm. What it holds counts as memory.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shm_mib: Option<u32>,
}

impl Resources {
    pub fn gpu_count(&self) -> u8 {
        self.gpu.as_ref().map_or(0, |request| request.count)
    }

    pub fn reserved_memory_mib(&self) -> u32 {
        self.memory_reserve_mib.unwrap_or(self.memory_mib)
    }

    // The memory that it gets only while its worker has some to spare.
    pub fn burst_memory_mib(&self) -> u32 {
        self.memory_mib.saturating_sub(self.reserved_memory_mib())
    }

    // What a guest that starts with `used_bytes` of memory needs at once beyond
    // its reserve.
    pub fn filled_memory_mib(&self, used_bytes: u64) -> u64 {
        used_bytes
            .div_ceil(MIB)
            .saturating_sub(self.reserved_memory_mib().into())
            .min(self.burst_memory_mib().into())
    }

    // For `sandboxes` that can't sleep when their worker runs out of memory.
    pub(crate) fn check_reserves_all(&self, sandboxes: &str) -> Result<()> {
        if self.memory_reserve_mib.is_some() {
            return Err(Error::invalid(format!(
                "a sandbox with memory_reserve_mib may have to sleep, which {sandboxes} can't"
            )));
        }
        Ok(())
    }

    // Programs that use a GPU pass tensors between processes in shared memory.
    pub fn shared_memory_mib(&self) -> u32 {
        self.shm_mib.unwrap_or_else(|| {
            if self.gpu.is_some() {
                GPU_SHM_MIB.min(self.memory_mib)
            } else {
                DEFAULT_SHM_MIB
            }
        })
    }
}

impl Default for Resources {
    fn default() -> Self {
        Self {
            vcpus: 1,
            memory_mib: 512,
            memory_reserve_mib: None,
            writable_mib: 2048,
            gpu: None,
            shm_mib: None,
        }
    }
}

impl Validate for Resources {
    fn validate(&self) -> Result<()> {
        range::check("vcpus", self.vcpus, 1..=MAX_VCPUS)?;
        range::check(
            "memory_mib",
            self.memory_mib,
            MIN_MEMORY_MIB..=MAX_MEMORY_MIB,
        )?;
        if let Some(reserve) = self.memory_reserve_mib {
            range::check(
                "memory_reserve_mib",
                reserve,
                MIN_MEMORY_MIB..=self.memory_mib,
            )?;
        }

        range::check(
            "writable_mib",
            self.writable_mib,
            MIN_WRITABLE_MIB..=MAX_WRITABLE_MIB,
        )?;
        if let Some(gpu) = &self.gpu {
            gpu.validate()?;
        }

        if let Some(shm) = self.shm_mib {
            range::check("shm_mib", shm, 1..=self.memory_mib)?;
        }
        Ok(())
    }
}
