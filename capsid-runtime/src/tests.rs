use capsid_protocol::ContentDigest;

use crate::{
    Artifact,
    firecracker::{Guest, GuestBundle},
};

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
