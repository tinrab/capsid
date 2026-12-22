use std::{fs, os::unix::fs::MetadataExt};

use capsid_core::testing::Result;
use capsid_model::EgressPolicy;
use capsid_protocol::{ContentDigest, boot::Network};

use crate::{
    Artifact,
    firecracker::{Guest, GuestBundle},
    guest_network,
};

#[test]
fn test_artifacts_copy_across_filesystems_and_reject_changed_bytes() -> Result {
    let input = tempfile::tempdir()?;
    let output = tempfile::tempdir_in("/dev/shm")?;
    assert_ne!(
        fs::metadata(input.path())?.dev(),
        fs::metadata(output.path())?.dev()
    );
    let path = input.path().join("runtime");
    let bytes = vec![0x5a; 256 * 1024];
    fs::write(&path, &bytes)?;
    let asset = Artifact {
        path: path.clone(),
        digest: ContentDigest::of(&bytes),
        size_bytes: capsid_core::len_u64(bytes.len()),
    };
    asset.install(&output.path().join("verified"))?;
    assert_eq!(fs::read(output.path().join("verified"))?, bytes);
    fs::write(&path, vec![0x6b; bytes.len()])?;
    assert!(asset.install(&output.path().join("changed")).is_err());
    Ok(())
}

#[test]
fn test_egress_takes_the_default_route_and_private_services_alone_take_their_range() {
    assert_eq!(guest_network(EgressPolicy::None, false), Network::Isolated);
    assert_eq!(guest_network(EgressPolicy::None, true), Network::Private);
    assert_eq!(guest_network(EgressPolicy::Public, false), Network::Egress);
    assert_eq!(guest_network(EgressPolicy::Public, true), Network::Egress);
}

#[test]
fn test_a_worker_boots_only_its_own_kernel_and_runtime_disk() {
    let artifact = |bytes: &[u8]| Artifact::cached(ContentDigest::of(bytes), 1);
    let (kernel, runtime, other) = (
        artifact(b"kernel"),
        artifact(b"runtime"),
        artifact(b"other"),
    );
    let bundle = |kernel: &Artifact, runtime: &Artifact| GuestBundle {
        kernel: kernel.digest.clone(),
        runtime: runtime.digest.clone(),
    };
    let mut guest = Guest::new(bundle(&kernel, &runtime));
    assert!(guest.check(&kernel, &runtime).is_ok());
    for (kernel, runtime) in [(&other, &runtime), (&kernel, &other)] {
        let Err(error) = guest.check(kernel, runtime) else {
            panic!("a foreign kernel or runtime disk was accepted");
        };
        assert!(error.to_string().contains("prepare it again"), "{error}");
    }

    guest.earlier.push(bundle(&other, &other));
    assert!(guest.check(&other, &other).is_ok());
    assert!(guest.check(&other, &runtime).is_err());
}
