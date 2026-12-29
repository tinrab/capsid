use std::{fs, os::unix::fs::MetadataExt as _, path::Path};

use capsid_protocol::{
    boot::{
        CONTAINER_AGENT, CONTAINER_CHANNEL, CONTAINER_DATA, CONTAINER_UPPER, CONTAINERS_DIRECTORY,
        Network, RUN_DIRECTORY, RUN_OPTIONS,
    },
    volume::{hidden_lower, hidden_output},
};
use rustix::fs::{major, minor};
use serde_json::{Value, json};

use crate::{
    Result,
    gpu::{DENOISER, GUEST_DENOISER, GUEST_LIBRARIES},
    gvisor::{Placement, Sandbox},
};

pub(crate) const CONFIG_FILE: &str = "config.json";

pub(crate) const OCI_VERSION: &str = "1.1.0";

// `runsc` forwards the driver's calls for these uses only.
const GPU_ENVIRONMENT: [&str; 1] = ["NVIDIA_DRIVER_CAPABILITIES=compute,utility"];

const DEVICE_MODE: u32 = 0o666;

const OPEN_FILES: u64 = 1_048_576;

// What Docker gives a container, without NET_RAW, and SYS_ADMIN, with which
// the agent mounts writable datasets. It drops that before it starts a process,
// unless the sandbox runs containers of its own.
const CAPABILITIES: [&str; 14] = [
    "CAP_AUDIT_WRITE",
    "CAP_CHOWN",
    "CAP_DAC_OVERRIDE",
    "CAP_FOWNER",
    "CAP_FSETID",
    "CAP_KILL",
    "CAP_MKNOD",
    "CAP_NET_BIND_SERVICE",
    "CAP_SETFCAP",
    "CAP_SETGID",
    "CAP_SETPCAP",
    "CAP_SETUID",
    "CAP_SYS_ADMIN",
    "CAP_SYS_CHROOT",
];

pub(crate) fn config(sandbox: &Sandbox) -> Result<Value> {
    Ok(json!({
        "ociVersion": OCI_VERSION,
        "process": {
            "user": {"uid": 0, "gid": 0},
            "args": [CONTAINER_AGENT],
            "env": if sandbox.gpus.is_some() { &GPU_ENVIRONMENT[..] } else { &[] },
            "cwd": "/",
            "capabilities": {
                "bounding": CAPABILITIES,
                "effective": CAPABILITIES,
                "permitted": CAPABILITIES,
            },
            "noNewPrivileges": true,
            "rlimits": [
                {"type": "RLIMIT_NOFILE", "soft": OPEN_FILES, "hard": OPEN_FILES},
                // The memory limit of the attempt's unit counts locked memory.
                {"type": "RLIMIT_MEMLOCK", "soft": u64::MAX, "hard": u64::MAX},
            ],
        },
        "root": {"path": sandbox.root(), "readonly": false},
        "hostname": sandbox.hostname,
        "mounts": mounts(sandbox),
        "annotations": annotations(sandbox),
        "linux": {
            "namespaces": namespaces(sandbox.network),
            "devices": devices(sandbox)?,
        },
    }))
}

// `runsc` would serve the directory of the containers from the host, where
// BuildKit misses files that a layer deletes. With these it keeps the directory
// in its own tmpfs, and that in a file on the private disk.
fn annotations(sandbox: &Sandbox) -> Value {
    let Some(size) = sandbox.containers_mib else {
        return json!({});
    };
    json!({
        "dev.gvisor.spec.mount.containers.source": sandbox.containers(),
        "dev.gvisor.spec.mount.containers.type": "tmpfs",
        "dev.gvisor.spec.mount.containers.share": "container",
        "dev.gvisor.spec.mount.containers.options": format!("rw,size={size}m"),
    })
}

fn devices(sandbox: &Sandbox) -> Result<Vec<Value>> {
    sandbox
        .gpus
        .iter()
        .flat_map(|gpus| &gpus.nodes)
        .map(|node| {
            let device = fs::metadata(node)?.rdev();
            Ok(json!({
                "path": node,
                "type": "c",
                "major": major(device),
                "minor": minor(device),
                "fileMode": DEVICE_MODE,
                "uid": 0,
                "gid": 0,
            }))
        })
        .collect()
}

fn mounts(sandbox: &Sandbox) -> Vec<Value> {
    let mut mounts = vec![
        json!({"destination": "/proc", "type": "proc", "source": "proc"}),
        json!({"destination": "/dev", "type": "tmpfs", "source": "tmpfs"}),
        json!({
            "destination": "/sys", "type": "sysfs", "source": "sysfs",
            "options": ["ro", "nosuid", "noexec", "nodev"],
        }),
        json!({"destination": "/dev/pts", "type": "devpts", "source": "devpts"}),
        json!({
            "destination": "/dev/shm", "type": "tmpfs", "source": "shm",
            "options": [
                "mode=1777", "nosuid", "nodev", format!("size={}m", sandbox.shared_memory_mib),
            ],
        }),
        json!({
            "destination": RUN_DIRECTORY, "type": "tmpfs", "source": "tmpfs",
            "options": RUN_OPTIONS
                .split(',')
                .chain(["nodev", "nosuid", "noexec"])
                .collect::<Vec<_>>(),
        }),
        bind(&sandbox.agent, CONTAINER_AGENT, true),
        bind(&sandbox.channel, CONTAINER_CHANNEL, true),
        bind(&sandbox.data(), CONTAINER_DATA, false),
        // What the sandbox changed, which `capsid commit` reads.
        bind(&sandbox.upper(), CONTAINER_UPPER, true),
    ];
    if sandbox.containers_mib.is_some() {
        mounts.push(bind(&sandbox.containers(), CONTAINERS_DIRECTORY, false));
    }

    if let Some(gpus) = &sandbox.gpus {
        mounts.push(bind(&gpus.libraries, GUEST_LIBRARIES, true));
        // Older drivers have none.
        let denoiser = gpus.libraries.join(DENOISER);
        if denoiser.is_file() {
            mounts.push(bind(&denoiser, GUEST_DENOISER, true));
        }
    }

    mounts.extend(
        sandbox
            .volumes
            .iter()
            .enumerate()
            .map(|(index, volume)| bind(&sandbox.volume(index), &volume.target, volume.read_only)),
    );
    // The agent lays a writable version's overlay, and binds a new version
    // inside it, from where these are bound out of view.
    mounts.extend(sandbox.datasets.iter().enumerate().map(|(index, dataset)| {
        match (&dataset.source, dataset.placement) {
            (Some(source), Placement::Hidden) => bind(source, &hidden_lower(index), true),
            (Some(source), Placement::Target) => bind(source, &dataset.target, true),
            (None, Placement::Hidden) => bind(
                &sandbox.written_dataset(index),
                &hidden_output(index),
                false,
            ),
            (None, Placement::Target) => {
                bind(&sandbox.written_dataset(index), &dataset.target, false)
            }
        }
    }));
    mounts
}

fn bind(source: &Path, target: &str, read_only: bool) -> Value {
    json!({
        "destination": target,
        "type": "bind",
        "source": source,
        "options": ["bind", "nosuid", "nodev", if read_only { "ro" } else { "rw" }],
    })
}

// A sandbox with a network takes over the interfaces of the namespace that the
// launcher made, which the supervisor configured.
fn namespaces(network: Network) -> Vec<Value> {
    let mut namespaces: Vec<_> = ["pid", "ipc", "uts", "mount"]
        .into_iter()
        .map(|kind| json!({"type": kind}))
        .collect();
    namespaces.push(match network {
        Network::Isolated => json!({"type": "network"}),
        Network::Egress | Network::Private => {
            json!({"type": "network", "path": "/proc/self/ns/net"})
        }
    });
    namespaces
}
