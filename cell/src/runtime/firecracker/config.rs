use std::{fs, os::unix::fs::PermissionsExt, path::Path};

use serde::Serialize;

use crate::{error::Result, host};

const GUEST_CID: u32 = 3;
const GUEST_MAC: &str = "02:fc:00:00:00:02";
const KERNEL_ARGUMENTS: &str = "console=ttyS0 reboot=k panic=1 pci=off root=/dev/vda ro init=/init";

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct VmConfig {
    boot_source: BootSource,
    machine_config: MachineConfig,
    drives: Vec<Drive>,
    vsock: Vsock,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    network_interfaces: Vec<NetworkInterface>,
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
pub(crate) struct Drive {
    drive_id: String,
    path_on_host: String,
    is_root_device: bool,
    is_read_only: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    cache_type: Option<CacheType>,
}

// Firecracker spells its cache types in PascalCase.
#[derive(Serialize)]
enum CacheType {
    Writeback,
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
    pub(crate) fn root(id: &str, path: String) -> Self {
        Self {
            drive_id: id.to_owned(),
            path_on_host: path,
            is_root_device: true,
            is_read_only: true,
            cache_type: None,
        }
    }

    pub(crate) fn read_only(id: &str, path: String) -> Self {
        Self {
            drive_id: id.to_owned(),
            path_on_host: path,
            is_root_device: false,
            is_read_only: true,
            cache_type: None,
        }
    }

    pub(crate) fn writable(id: &str, path: String) -> Self {
        Self::cached(id, path, false)
    }

    pub(crate) fn cached(id: &str, path: String, read_only: bool) -> Self {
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
    pub(crate) fn create(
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
        }
    }

    pub(crate) fn drive(mut self, drive: Drive) -> Self {
        self.drives.push(drive);
        self
    }

    pub(crate) fn with_network(mut self) -> Self {
        self.network_interfaces.push(NetworkInterface {
            iface_id: "eth0",
            host_dev_name: "guest0",
            guest_mac: GUEST_MAC,
        });
        self
    }

    pub(crate) fn write(&self, path: &Path) -> Result<()> {
        host::atomic_json(path, self)?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o444))?;
        Ok(())
    }
}
