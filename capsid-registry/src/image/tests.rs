use capsid_core::Category;
use serde_json::{Value, json};

use super::*;

fn metadata(entries: &mut Vec<Metadata>, value: Value, media: &str) -> Result<Descriptor> {
    let bytes = serde_json::to_vec(&value)?;
    let descriptor: Descriptor = serde_json::from_value(json!({
        "mediaType": media, "digest": ContentDigest::of(&bytes), "size": bytes.len()
    }))?;
    entries.push(Metadata {
        descriptor: descriptor.clone(),
        bytes,
    });
    Ok(descriptor)
}

fn candidate(entries: &mut Vec<Metadata>, changes: Value) -> Result<Descriptor> {
    let mut config =
        json!({"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":[]}});
    if let (Some(config), Some(changes)) = (config.as_object_mut(), changes.as_object()) {
        config.extend(changes.clone());
    }
    let config = metadata(entries, config, "application/vnd.oci.image.config.v1+json")?;
    metadata(
        entries,
        json!({"schemaVersion":2,"config":config,"layers":[]}),
        "application/vnd.oci.image.manifest.v1+json",
    )
}

fn select(root: &Descriptor, entries: &[Metadata]) -> Result<Descriptor> {
    selection::select(&Collected(entries), slice::from_ref(root))
}

#[test]
fn test_unsupported_config_profiles_do_not_hide_the_supported_index_entry() -> Result<()> {
    for changes in [
        json!({"variant":"v3"}),
        json!({"os.features":["required-feature"]}),
    ] {
        let mut entries = Vec::new();
        let supported = candidate(&mut entries, json!({}))?;
        let unsupported = candidate(&mut entries, changes)?;
        let root = metadata(
            &mut entries,
            json!({"schemaVersion":2,"manifests":[supported,unsupported]}),
            "application/vnd.oci.image.index.v1+json",
        )?;
        assert_eq!(select(&root, &entries)?, supported);
    }
    Ok(())
}

#[test]
fn test_unsupported_only_and_ambiguous_indexes_fail() -> Result<()> {
    let mut entries = Vec::new();
    let unsupported = candidate(&mut entries, json!({"variant":"v3"}))?;
    assert!(matches!(
        select(&unsupported, &entries),
        Err(error) if error.category() == Category::Unsupported
    ));
    let supported = candidate(&mut entries, json!({"variant":"v1"}))?;
    assert_eq!(select(&supported, &entries)?, supported);
    let other = candidate(&mut entries, json!({}))?;
    let root = metadata(
        &mut entries,
        json!({"schemaVersion":2,"manifests":[supported,other]}),
        "application/vnd.oci.image.index.v1+json",
    )?;
    assert!(select(&root, &entries).is_err());
    Ok(())
}

#[test]
fn test_index_platform_features_exclude_the_entry() -> Result<()> {
    let mut entries = Vec::new();
    let supported = candidate(&mut entries, json!({}))?;
    let mut child = serde_json::to_value(&supported)?;
    child["platform"] = json!({"os":"linux","architecture":"amd64","os.features":["required"]});
    let root = metadata(
        &mut entries,
        json!({"schemaVersion":2,"manifests":[child]}),
        "application/vnd.oci.image.index.v1+json",
    )?;
    assert!(matches!(
        select(&root, &entries),
        Err(error) if error.category() == Category::Unsupported
    ));
    Ok(())
}

#[test]
fn test_saved_resolutions_round_trip_and_reject_tampering() -> Result<()> {
    let mut entries = Vec::new();
    let manifest = candidate(&mut entries, json!({}))?;
    let wire = ResolutionWire {
        reference: "localhost/example:latest"
            .parse()
            .map_err(|_| Error::invalid("test registry reference"))?,
        root: manifest.clone(),
        manifest: manifest.clone(),
        metadata: entries,
    };
    let saved = serde_json::to_value(wire)?;
    let restored: ResolvedImage = serde_json::from_value(saved.clone())?;
    assert_eq!(restored.manifest(), &manifest);
    let mut tampered = saved.clone();
    tampered["metadata"][0]["bytes"][0] = json!(b'[');
    assert!(serde_json::from_value::<ResolvedImage>(tampered).is_err());
    let mut unknown = saved;
    unknown["selection_policy"] = json!("legacy");
    assert!(serde_json::from_value::<ResolvedImage>(unknown).is_err());
    Ok(())
}
