use std::path::PathBuf;

use capsid_protocol::ContentDigest;

use crate::{Artifact, GuestAssets, GuestBundle, firecracker::VmFiles};

#[test]
fn test_a_worker_runs_only_kernels_and_runtime_disks_that_it_had() {
    let artifact = |name: &str| Artifact {
        path: PathBuf::from(name),
        digest: ContentDigest::of(name.as_bytes()),
        size_bytes: 1,
    };
    let mut assets = GuestAssets {
        fingerprint: "fingerprint".to_owned(),
        agent: artifact("agent"),
        kernel: artifact("kernel"),
        runtime_disk: artifact("runtime"),
        builder_disk: artifact("builder"),
        script_host: artifact("script-host"),
        build: artifact("build"),
        earlier: Vec::new(),
    };
    let files = |kernel: &str, runtime_disk: &str| VmFiles {
        kernel: artifact(kernel),
        runtime_disk: artifact(runtime_disk),
        application: artifact("application"),
    };
    assert!(assets.check_guest(&files("kernel", "runtime")).is_ok());
    assert!(assets.check_guest(&files("other", "runtime")).is_err());
    assert!(assets.check_guest(&files("kernel", "other")).is_err());

    assets.earlier.push(GuestBundle {
        kernel: artifact("other").digest,
        runtime_disk: artifact("other").digest,
    });
    assert!(assets.check_guest(&files("other", "other")).is_ok());
    assert!(assets.check_guest(&files("other", "runtime")).is_err());
}
