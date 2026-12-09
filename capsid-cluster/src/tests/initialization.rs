use std::fs::File;

use capsid_core::files;
use capsid_host::StateRoot;
use capsid_protocol::ContentDigest;

use super::*;

#[test]
fn test_management_endpoints_require_explicit_private_addresses_and_ports() -> Result {
    for value in [
        "0.0.0.0:9000",
        "127.0.0.1:0",
        "1.1.1.1:443",
        "[::]:9000",
        "[2001:4860::1]:443",
    ] {
        assert!(value.parse::<Endpoint>().is_err(), "{value}");
    }
    for value in [
        "127.0.0.1:9000",
        "10.0.0.2:9000",
        "[::1]:9000",
        "[fd00::1]:9000",
    ] {
        value.parse::<Endpoint>()?;
    }
    Ok(())
}

#[test]
fn test_bootstrap_retries_preserve_keys_rebuild_a_lost_registry_and_refuse_foreign_endpoints()
-> Result {
    let root = tempfile::tempdir()?;
    let node = NodeId::new();
    let address = endpoint()?;
    let first = initialize(
        &StateRoot::new(root.path()),
        &Authority::isolated(&StateRoot::new(root.path()).controller_db())?,
        node,
        address,
        ControlTransport::Tcp,
    )?;
    let second = initialize(
        &StateRoot::new(root.path()),
        &Authority::isolated(&StateRoot::new(root.path()).controller_db())?,
        node,
        address,
        ControlTransport::Tcp,
    )?;
    assert_eq!(first.info.id, second.info.id);
    assert_eq!(
        ContentDigest::of(first.ca_key.as_bytes()),
        ContentDigest::of(second.ca_key.as_bytes())
    );
    assert!(
        initialize(
            &StateRoot::new(root.path()),
            &Authority::isolated(&StateRoot::new(root.path()).controller_db())?,
            NodeId::new(),
            address,
            ControlTransport::Tcp
        )
        .is_err()
    );
    assert!(
        initialize(
            &StateRoot::new(root.path()),
            &Authority::isolated(&StateRoot::new(root.path()).controller_db())?,
            node,
            endpoint()?,
            ControlTransport::Tcp
        )
        .is_err()
    );
    // The registry is replicated through the controller log, so a lost copy
    // is rebuilt rather than refused.
    for suffix in ["", "-wal", "-shm"] {
        let _ = fs::remove_file(root.path().join(format!("controller.db.registry{suffix}")));
    }
    let rebuilt = initialize(
        &StateRoot::new(root.path()),
        &Authority::isolated(&StateRoot::new(root.path()).controller_db())?,
        node,
        address,
        ControlTransport::Tcp,
    )?;
    assert_eq!(rebuilt.info.id, first.info.id);
    Ok(())
}

#[test]
fn test_interrupted_bootstrap_resumes_a_staged_key_and_empty_registry() -> Result {
    let root = tempfile::tempdir()?;
    let directory = StateRoot::new(root.path()).cluster();
    files::private_directory(&directory)?;
    let initial = bootstrap(NodeId::new(), endpoint()?)?;
    capsid_host::atomic_json(&StateRoot::new(root.path()).cluster().bootstrap(), &initial)?;
    File::create(directory.join("registry.db"))?;
    let resumed = initialize(
        &StateRoot::new(root.path()),
        &Authority::isolated(&StateRoot::new(root.path()).controller_db())?,
        initial.node,
        initial.endpoint,
        ControlTransport::Tcp,
    )?;
    assert_eq!(resumed.info.id, initial.info.id);
    assert_eq!(
        ContentDigest::of(resumed.ca_key.as_bytes()),
        ContentDigest::of(initial.ca_key.as_bytes())
    );
    assert!(!StateRoot::new(root.path()).cluster().bootstrap().exists());
    Registry::open(
        &Authority::isolated(&StateRoot::new(root.path()).controller_db())?,
        resumed.clone(),
    )?;
    Ok(())
}

#[test]
fn test_libp2p_control_without_a_profile_rejects_before_bootstrap_persistence() -> Result {
    let root = tempfile::tempdir()?;
    let result = initialize(
        &StateRoot::new(root.path()),
        &Authority::isolated(&StateRoot::new(root.path()).controller_db())?,
        NodeId::new(),
        endpoint()?,
        ControlTransport::Libp2p,
    );
    assert_eq!(
        result.err().map(|e| e.category()),
        Some(Category::InvalidInput)
    );
    assert!(!root.path().join("cluster").exists());
    Ok(())
}
