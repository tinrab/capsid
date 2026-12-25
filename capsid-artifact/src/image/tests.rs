use std::path::PathBuf;

use capsid_core::testing::Result;
use capsid_runtime::ArtifactError;

use super::*;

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
