use std::{fs, os::unix::fs::PermissionsExt, path::Path};

use capsid_core::named_enum;
use capsid_protocol::network;
use serde::{Deserialize, Serialize};

use crate::error::Result;

const GUEST_CID: u32 = 3;

const KERNEL_ARGUMENTS: &str = "console=ttyS0 reboot=k panic=1 pci=off root=/dev/vda ro init=/init";

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
pub struct VmConfig {
    boot_source: BootSource,

    machine_config: MachineConfig,

    drives: Vec<Drive>,

    vsock: Vsock,

    #[serde(skip_serializing_if = "Vec::is_empty")]
    network_interfaces: Vec<NetworkInterface>,

    balloon: Balloon,
}

// The guest reports the pages it frees and Firecracker drops them, so the
// host gets the memory back while the guest still sees all of it. It never
// inflates, and gives pages back to a guest short of memory.
#[derive(Serialize)]
struct Balloon {
    amount_mib: u64,

    deflate_on_oom: bool,

    free_page_reporting: bool,
}

#[derive(Serialize)]
struct BootSource {
    kernel_image_path: String,

    boot_args: String,
}

#[derive(Serialize)]
struct MachineConfig {
    vcpu_count: u64,

    mem_size_mib: u64,
}

#[derive(Serialize)]
pub struct Drive {
    drive_id: String,

    path_on_host: String,

    is_root_device: bool,

    is_read_only: bool,

    #[serde(skip_serializing_if = "Option::is_none")]
    cache_type: Option<CacheType>,
}

// Firecracker spells its cache types in PascalCase.
named_enum! {
    #[derive(Clone, Copy, Serialize, Deserialize)]
    enum CacheType {
        Writeback = "Writeback",
    }
}

#[derive(Serialize)]
struct Vsock {
    guest_cid: u32,

    uds_path: String,
}

#[derive(Serialize)]
struct NetworkInterface {
    iface_id: &'static str,

    host_dev_name: &'static str,

    guest_mac: &'static str,
}

impl Drive {
    pub fn root(id: &str, path: String) -> Self {
        Self {
            drive_id: id.to_owned(),
            path_on_host: path,
            is_root_device: true,
            is_read_only: true,
            cache_type: None,
        }
    }

    pub fn read_only(id: &str, path: String) -> Self {
        Self {
            drive_id: id.to_owned(),
            path_on_host: path,
            is_root_device: false,
            is_read_only: true,
            cache_type: None,
        }
    }

    pub fn writable(id: &str, path: String) -> Self {
        Self::cached(id, path, false)
    }

    pub fn cached(id: &str, path: String, read_only: bool) -> Self {
        Self {
            drive_id: id.to_owned(),
            path_on_host: path,
            is_root_device: false,
            is_read_only: read_only,
            cache_type: Some(CacheType::Writeback),
        }
    }
}

impl VmConfig {
    pub fn new(
        kernel: String,
        boot_argument: &str,
        vcpus: u64,
        memory_mib: u64,
        vsock: String,
    ) -> Self {
        Self {
            boot_source: BootSource {
                kernel_image_path: kernel,
                boot_args: format!("{KERNEL_ARGUMENTS} {boot_argument}"),
            },
            machine_config: MachineConfig {
                vcpu_count: vcpus,
                mem_size_mib: memory_mib,
            },
            drives: Vec::new(),
            vsock: Vsock {
                guest_cid: GUEST_CID,
                uds_path: vsock,
            },
            network_interfaces: Vec::new(),
            balloon: Balloon {
                amount_mib: 0,
                deflate_on_oom: true,
                free_page_reporting: true,
            },
        }
    }

    pub fn drive(mut self, drive: Drive) -> Self {
        self.drives.push(drive);
        self
    }

    pub(crate) fn with_network(mut self) -> Self {
        self.network_interfaces.push(NetworkInterface {
            iface_id: "eth0",
            host_dev_name: "guest0",
            guest_mac: network::GUEST_MAC,
        });
        self
    }

    pub fn write(&self, path: &Path) -> Result<()> {
        capsid_host::atomic_json(path, self)?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o444))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_every_vm_has_a_balloon_that_reports_free_pages_and_never_inflates() -> Result {
        let config = VmConfig::new("vmlinux".to_owned(), "", 1, 512, "vsock".to_owned());
        let value = serde_json::to_value(&config)?;
        assert_eq!(
            value["balloon"],
            serde_json::json!({
                "amount_mib": 0,
                "deflate_on_oom": true,
                "free_page_reporting": true
            })
        );
        Ok(())
    }
}
