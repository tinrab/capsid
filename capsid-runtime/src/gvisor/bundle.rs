use std::path::Path;

use capsid_protocol::boot::{CONTAINER_CHANNEL, CONTAINER_DATA, CONTAINER_UPPER, Network};
use serde_json::{Value, json};

use crate::gvisor::Sandbox;

pub(crate) const CONFIG_FILE: &str = "config.json";

const OCI_VERSION: &str = "1.1.0";

const AGENT: &str = "/.capsid/agent";

const OPEN_FILES: u64 = 1024 * 1024;

// What Docker gives a container, without NET_RAW.
const CAPABILITIES: [&str; 13] = [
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
    "CAP_SYS_CHROOT",
];

pub(crate) fn config(sandbox: &Sandbox) -> Value {
    json!({
        "ociVersion": OCI_VERSION,
        "process": {
            "user": {"uid": 0, "gid": 0},
            "args": [AGENT],
            "env": [],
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
        "linux": {"namespaces": namespaces(sandbox.network)},
    })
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
        // Sockets, identity files, and up to 16 secret files of 64 KiB, as in a
        // VM or a container.
        json!({
            "destination": "/run/capsid", "type": "tmpfs", "source": "tmpfs",
            "options": ["mode=0755", "size=2m", "nodev", "nosuid", "noexec"],
        }),
        bind(&sandbox.agent, AGENT, true),
        bind(&sandbox.channel, CONTAINER_CHANNEL, false),
        bind(&sandbox.data(), CONTAINER_DATA, false),
        // What the sandbox changed, which `capsid commit` reads.
        bind(&sandbox.upper(), CONTAINER_UPPER, true),
    ];
    mounts.extend(
        sandbox
            .volumes
            .iter()
            .enumerate()
            .map(|(index, volume)| bind(&sandbox.volume(index), &volume.target, volume.read_only)),
    );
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
