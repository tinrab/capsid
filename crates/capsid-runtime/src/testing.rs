use std::sync::Arc;

pub use capsid_model::testing::{image_id, instance_spec, valid_name};
use capsid_protocol::ContentDigest;

use crate::{Artifact, Drivers, GuestAssets, firecracker::Firecracker};

fn guest_assets() -> GuestAssets {
    let artifact = |name: &str| Artifact {
        path: format!("/unused/{name}").into(),
        digest: ContentDigest::of(name.as_bytes()),
        size_bytes: 0,
    };
    GuestAssets {
        fingerprint: "test".to_owned(),
        agent: artifact("agent"),
        kernel: artifact("kernel"),
        runtime_disk: artifact("runtime-disk"),
        builder_disk: artifact("builder-disk"),
        script_host: artifact("script-host"),
        build: artifact("build"),
        earlier: Vec::new(),
    }
}

// Drivers that are never executed.
pub fn drivers() -> Drivers {
    Drivers {
        executable: "/unused/capsid".into(),
        guest_assets: Some(Arc::new(guest_assets())),
        systemd: None,
        firecracker: Some(Firecracker {
            firecracker: "/unused/firecracker".into(),
            jailer: None,
            strict_kernel: false,
        }),
        gvisor: None,
        docker: None,
        host: None,
    }
}
