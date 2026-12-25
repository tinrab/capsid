use std::path::Path;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use capsid_host::{StateRoot, secret::SealingKey};
use capsid_model::time::UnixMillis;

use super::*;
use crate::{
    bootstrap,
    testing::{Cluster, enroll},
};

#[test]
fn test_bootstrap_retries_preserve_keys_rebuild_a_lost_registry_and_refuse_foreign_endpoints()
-> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let node = NodeId::new();
    let address = endpoint()?;
    let first = initialize(
        &state,
        &Authority::isolated(&state.controller_db())?,
        node,
        address,
        ControlTransport::Tcp,
    )?;
    let second = initialize(
        &state,
        &Authority::isolated(&state.controller_db())?,
        node,
        address,
        ControlTransport::Tcp,
    )?;
    assert_eq!(first.info.id, second.info.id);
    assert_eq!(first.info.ca_certificate, second.info.ca_certificate);
    assert!(
        initialize(
            &state,
            &Authority::isolated(&state.controller_db())?,
            NodeId::new(),
            address,
            ControlTransport::Tcp
        )
        .is_err()
    );
    assert!(
        initialize(
            &state,
            &Authority::isolated(&state.controller_db())?,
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
        &state,
        &Authority::isolated(&state.controller_db())?,
        node,
        address,
        ControlTransport::Tcp,
    )?;
    assert_eq!(rebuilt.info.id, first.info.id);
    Ok(())
}

#[test]
fn test_a_sealed_controller_starts_but_signs_nothing_until_it_is_unsealed() -> Result {
    let cluster = Cluster::create()?;
    let state = StateRoot::new(cluster.path());
    let keyring = cluster.authority.keyring();
    let root = SealingKey::random()?;
    keyring.unseal(root.clone());
    let mut registry = cluster.registry()?;
    assert!(!registry.ca_key_sealed()?);
    registry.seal_ca_key()?;
    assert!(registry.ca_key_sealed()?);
    let member = cluster.worker()?;
    drop((registry, keyring));
    let Cluster {
        authority,
        root: directory,
        identity,
    } = cluster;
    drop(authority);

    let authority = Authority::isolated(&state.controller_db())?;
    let started = bootstrap::initialize(&state, &authority, identity.node)?;
    let signatory = authority.signatory();
    assert_eq!(signatory.node(), Some(identity.node));
    let mut registry = Registry::open(&authority, started)?;
    let now = UnixMillis::now();
    assert!(registry.authorize(&member.peer, now, Role::Worker).is_ok());
    let refused = enroll(&mut registry, Role::Worker, now).map(drop);
    assert!(refused.is_err_and(|error| error.category() == Category::Busy));

    authority.keyring().unseal(SealingKey::random()?);
    assert!(enroll(&mut registry, Role::Worker, now).is_err());
    authority.keyring().unseal(root);
    enroll(&mut registry, Role::Worker, now)?;
    drop(directory);
    Ok(())
}

// How `bytes` look inside base64 text, for each of the three places in a group
// where they can begin.
fn encoded(bytes: &[u8]) -> Vec<String> {
    (0..3)
        .map(|offset| {
            let padded = [&vec![0; offset], bytes].concat();
            let text = STANDARD.encode(padded);
            text[4..text.len() - 4].to_owned()
        })
        .collect()
}

// Whether a file in `directory` has `wanted`.
fn contains(directory: &Path, wanted: &[u8]) -> Result<bool> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        let found = if kind.is_dir() {
            contains(&entry.path(), wanted)?
        } else {
            kind.is_file()
                && fs::read(entry.path())?
                    .windows(wanted.len())
                    .any(|window| window == wanted)
        };
        if found {
            return Ok(true);
        }
    }
    Ok(false)
}

#[test]
fn test_no_file_of_a_controller_has_the_plain_key_once_it_is_sealed() -> Result {
    let cluster = Cluster::create()?;
    let mut registry = cluster.registry()?;
    let key = registry.certificate_authority()?.key();
    // The log has the bytes of a change in base64.
    let logged = || -> Result<bool> {
        for text in encoded(&key) {
            if contains(cluster.path(), text.as_bytes())? {
                return Ok(true);
            }
        }
        Ok(false)
    };
    assert!(contains(cluster.path(), &key)?);
    assert!(logged()?);

    cluster.authority.keyring().unseal(SealingKey::random()?);
    registry.seal_ca_key()?;
    drop(registry);
    cluster.authority.compact()?;
    assert!(!contains(cluster.path(), &key)?);
    assert!(!logged()?);
    Ok(())
}
