use std::path::PathBuf;

use capsid_core::{Category, testing::Result};
use capsid_model::TransferId;
use capsid_runtime::ArtifactError;

use super::*;
use crate::{WriterKind, testing};

fn fixture(root: &StateRoot) -> Result<PathBuf> {
    let path = root.join("data");
    fs::write(&path, b"trusted test fixture")?;
    let digest = file_digest(&path)?;
    let artifact = || Artifact {
        path: "data".into(),
        digest: digest.clone(),
        size_bytes: 20,
    };
    let manifest = Manifest {
        schema_version: versions::PREPARED_IMAGE,
        architecture: ARCHITECTURE.to_owned(),
        guest_protocol_version: capsid_protocol::VERSION,
        kernel: artifact(),
        runtime: artifact(),
        application: artifact(),
        argv: vec!["/app/hello".to_owned()],
        env: BTreeMap::new(),
        process: Default::default(),
    };
    let path = root.join("prepared.json");
    fs::write(&path, serde_json::to_vec(&manifest)?)?;
    Ok(path)
}

#[test]
fn test_import_names_the_cached_artifact_it_could_not_link() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let cache = testing::configure(&state, None)?;
    let content = b"never written to the cache";
    let digest = ContentDigest::of(content);
    let bytes = testing::manifest(digest.hex(), &digest, len_u64(content.len()), "/app")?;
    let id = ContentDigest::of(&bytes);
    let (objects, metadata) = manifest_requirements(&id, &bytes)?;
    let writer = cache.reserve(
        TransferId::new(),
        objects,
        Some(metadata),
        WriterKind::Transfer,
    )?;
    let error = import_manifest(&state, &id, &bytes, &writer)
        .err()
        .ok_or("import succeeded without its artifact")?;
    assert!(
        matches!(
            &error,
            capsid_error::Error::Image(ImageError::Io { path, .. })
                if *path == state.artifact(&digest)
        ),
        "{error:?}"
    );
    Ok(())
}

#[test]
fn test_transport_objects_keep_sha256_identities_and_deduplicate_shared_content() -> Result {
    let root = tempfile::tempdir()?;
    let path = fixture(&StateRoot::new(root.path()))?;
    let prepared = PreparedImage::load(&path)?;
    let bytes = prepared.transfer_manifest()?;
    let id = ContentDigest::of(&bytes);
    let objects = transfer_objects(&id, &bytes)?;
    assert_eq!(objects.len(), 1);
    assert_eq!(objects[0].digest, prepared.kernel.digest);
    assert_eq!(objects[0].bytes, 20);
    assert!(transfer_objects(&ContentDigest::from_hex(&"0".repeat(64))?, &bytes).is_err());
    Ok(())
}

#[test]
fn test_container_manifests_transfer_only_their_archive_and_name_their_runtime() -> Result {
    let manifest: ContentDigest = format!("sha256:{}", "a".repeat(64)).parse()?;
    let bytes = container_manifest(
        Runtime::Docker,
        &manifest,
        &Artifact::cached(ContentDigest::from_hex(&"b".repeat(64))?, 42),
    )?;
    let id = ContentDigest::of(&bytes);
    let objects = transfer_objects(&id, &bytes)?;
    assert_eq!(objects.len(), 1);
    assert_eq!(objects[0].digest.hex(), "b".repeat(64));
    assert_eq!(objects[0].bytes, 42);
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let directory = state.image(&id);
    fs::create_dir_all(&directory)?;
    fs::write(directory.manifest(), &bytes)?;
    check_prepared(&state, &id, Runtime::Docker)?;
    assert!(check_prepared(&state, &id, Runtime::Firecracker).is_err());
    assert!(check_prepared(&state, &id, Runtime::Host).is_err());
    let host = container_manifest(
        Runtime::Host,
        &manifest,
        &Artifact::cached(ContentDigest::from_hex(&"b".repeat(64))?, 42),
    )?;
    assert_ne!(ContentDigest::of(&host), id);
    assert!(PreparedImage::load(&directory.manifest()).is_err());
    Ok(())
}

#[test]
fn test_manifest_check_does_not_open_artifacts_but_full_loading_still_requires_them() -> Result {
    let root = tempfile::tempdir()?;
    let path = fixture(&StateRoot::new(root.path()))?;
    fs::remove_file(root.path().join("data"))?;
    parse_manifest(&read_manifest_file(&path)?)?;
    assert!(matches!(
        PreparedImage::load(&path),
        Err(ImageError::Artifact(ArtifactError::Io { .. }))
    ));
    Ok(())
}

#[test]
fn test_a_damaged_manifest_is_the_hosts_fault() -> Result {
    let root = tempfile::tempdir()?;
    let path = fixture(&StateRoot::new(root.path()))?;
    fs::write(&path, b"{")?;
    let error = PreparedImage::load(&path)
        .err()
        .ok_or("a damaged manifest was loaded")?;
    assert!(matches!(error, ImageError::Damaged { .. }), "{error:?}");
    assert_eq!(error.category(), Category::Internal);
    Ok(())
}

#[test]
fn test_modified_artifact_is_rejected_before_use() -> Result {
    let root = tempfile::tempdir()?;
    let path = fixture(&StateRoot::new(root.path()))?;
    PreparedImage::load(&path)?;
    fs::write(root.path().join("data"), b"changed test fixture")?;
    assert!(matches!(
        PreparedImage::load(&path),
        Err(ImageError::Artifact(ArtifactError::Checksum { .. }))
    ));
    Ok(())
}

#[test]
fn test_path_traversal_is_rejected_even_for_an_existing_file() -> Result {
    let root = tempfile::tempdir()?;
    let path = fixture(&StateRoot::new(root.path()))?;
    let mut manifest: Manifest = serde_json::from_slice(&fs::read(&path)?)?;
    manifest.kernel.path = "../data".into();
    fs::write(&path, serde_json::to_vec(&manifest)?)?;
    assert!(matches!(
        PreparedImage::load(&path),
        Err(ImageError::Artifact(ArtifactError::Path))
    ));
    Ok(())
}
