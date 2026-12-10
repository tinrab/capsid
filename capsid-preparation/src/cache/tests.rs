use std::{collections::BTreeMap, fs, os::unix::fs::PermissionsExt};

use capsid_artifact::testing::{configure, publish_image};
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_protocol::image::ImageDefaults;

use super::*;

#[test]
fn test_conversion_identity_pins_manifest_assets_and_materialization_recipe() -> Result {
    let a = ContentDigest::read(b"manifest-a".as_slice())?;
    let b = ContentDigest::read(b"manifest-b".as_slice())?;
    assert_eq!(
        ConversionKey::create(&a, "assets-a")?,
        ConversionKey::create(&a, "assets-a")?
    );
    assert_ne!(
        ConversionKey::create(&a, "assets-a")?,
        ConversionKey::create(&b, "assets-a")?
    );
    assert_ne!(
        ConversionKey::create(&a, "assets-a")?,
        ConversionKey::create(&a, "assets-b")?
    );
    Ok(())
}

#[test]
fn test_conversion_ownership_is_exclusive_and_released_with_the_guard() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let key = ConversionKey::create(&ContentDigest::read(b"manifest".as_slice())?, "assets")?;
    let first = Conversion::claim(&state, &key)?;
    assert!(Conversion::claim(&state, &key).is_err());
    drop(first);
    Conversion::claim(&state, &key)?;
    Ok(())
}

#[test]
fn test_cached_prepared_manifest_bytes_must_match_their_content_identity() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let cache = configure(&state, None)?;
    let (id, _) = publish_image(&state, &cache, b"test artifact", "/echo")?;
    let manifest = ContentDigest::read(b"source manifest".as_slice())?;
    let key = ConversionKey::create(&manifest, "assets")?;
    let conversion = Conversion::claim(&state, &key)?;
    conversion.publish(&PreparedRecord {
        stored_mib: 1,
        id: id.clone(),
        manifest,
        assets: "assets".to_owned(),
        conversion: Some(key.clone()),
        defaults: ImageDefaults {
            entrypoint: vec!["/echo".to_owned()],
            command: Vec::new(),
            environment: BTreeMap::new(),
            working_directory: "/".to_owned(),
            user: "0".to_owned(),
            stop_signal: "SIGTERM".to_owned(),
        },
    })?;
    assert!(conversion.load(&state, &key)?.is_some());
    let path = state.image(&id).manifest();
    let mut changed = fs::read(&path)?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
    changed.push(b'\n');
    fs::write(path, changed)?;
    assert!(conversion.load(&state, &key).is_err());
    Ok(())
}
