use std::{
    fs,
    io::{self, Cursor},
    path::Path,
};

use capsid_core::{len_u64, testing::Result};
use capsid_image::{ImageLimits, Layer, Process, VerifiedImage, extend, unpack_transport};
use capsid_protocol::ContentDigest;
use flate2::write::GzEncoder;
use serde_json::{Value, json};

fn blob(root: &Path, bytes: &[u8], media: &str) -> Result<Value> {
    let digest = ContentDigest::read(bytes)?;
    fs::create_dir_all(root.join("blobs/sha256"))?;
    fs::write(root.join("blobs/sha256").join(digest.hex()), bytes)?;
    Ok(json!({"mediaType": media, "digest": digest, "size": bytes.len()}))
}

fn fixture(root: &Path, architecture: &str, diff_id: Option<&str>) -> Result<Value> {
    let mut archive = tar::Builder::new(Vec::new());
    let mut header = tar::Header::new_ustar();
    header.set_size(5);
    header.set_mode(0o644);
    header.set_cksum();
    archive.append_data(&mut header, "message", &b"works"[..])?;
    let layer = archive.into_inner()?;
    let layer_digest = ContentDigest::read(layer.as_slice())?.to_string();
    let layer = blob(root, &layer, "application/vnd.oci.image.layer.v1.tar")?;
    let config = json!({"architecture": architecture, "os":"linux", "config": {"Entrypoint":["/bin/echo"],"Cmd":["works"],"Env":["VALUE=old","VALUE=last=with-equals"],"User":"1001:1002","WorkingDir":"/workspace","StopSignal":"SIGUSR1"}, "rootfs":{"type":"layers","diff_ids":[diff_id.unwrap_or(&layer_digest)]}});
    let config = blob(
        root,
        &serde_json::to_vec(&config)?,
        "application/vnd.oci.image.config.v1+json",
    )?;
    let manifest = blob(
        root,
        &serde_json::to_vec(&json!({"schemaVersion":2,"config":config,"layers":[layer]}))?,
        "application/vnd.oci.image.manifest.v1+json",
    )?;
    let index = json!({"schemaVersion":2,"manifests":[manifest]});
    fs::write(root.join("index.json"), serde_json::to_vec(&index)?)?;
    fs::write(root.join("oci-layout"), r#"{"imageLayoutVersion":"1.0.0"}"#)?;
    Ok(index)
}

#[test]
fn test_verifies_content_chain_and_preserves_process_metadata() -> Result {
    let root = tempfile::tempdir()?;
    fixture(root.path(), "amd64", None)?;
    let image = VerifiedImage::load(root.path(), None, &ImageLimits::DISK)?;
    assert_eq!(image.defaults.argv(), ["/bin/echo", "works"]);
    assert_eq!(image.defaults.environment["VALUE"], "last=with-equals");
    assert_eq!(
        (
            image.defaults.user.as_str(),
            image.defaults.working_directory.as_str(),
            image.defaults.stop_signal.as_str()
        ),
        ("1001:1002", "/workspace", "SIGUSR1")
    );
    image.select_for_unpack(root.path())?;
    assert_eq!(
        VerifiedImage::load(root.path(), Some("capsid"), &ImageLimits::DISK)?.manifest,
        image.manifest
    );
    Ok(())
}

#[test]
fn test_modified_blob_and_wrong_diff_id_are_rejected() -> Result {
    let root = tempfile::tempdir()?;
    let index = fixture(root.path(), "amd64", None)?;
    let manifest = index["manifests"][0]["digest"]
        .as_str()
        .ok_or("missing digest")?;
    let path = root
        .path()
        .join("blobs/sha256")
        .join(manifest.strip_prefix("sha256:").ok_or("bad digest")?);
    fs::write(path, b"changed")?;
    assert!(VerifiedImage::load(root.path(), None, &ImageLimits::DISK).is_err());
    fixture(
        root.path(),
        "amd64",
        Some(&format!("sha256:{}", "0".repeat(64))),
    )?;
    assert!(
        VerifiedImage::load(root.path(), None, &ImageLimits::DISK)
            .is_err_and(|error| error.to_string().contains("DiffID"))
    );
    Ok(())
}

#[test]
fn test_transport_links_cannot_write_outside_its_owned_layout() -> Result {
    let temporary = tempfile::tempdir()?;
    let outside = temporary.path().join("outside");
    fs::write(&outside, b"preserve")?;
    let mut archive = tar::Builder::new(Vec::new());
    let mut header = tar::Header::new_ustar();
    header.set_entry_type(tar::EntryType::Symlink);
    header.set_mode(0o777);
    header.set_size(0);
    header.set_link_name(&outside)?;
    header.set_cksum();
    archive.append_data(&mut header, "index.json", io::empty())?;
    let bytes = archive.into_inner()?;
    assert!(
        unpack_transport(
            Cursor::new(bytes),
            &temporary.path().join("layout"),
            &ImageLimits::DISK
        )
        .is_err()
    );
    assert_eq!(fs::read(outside)?, b"preserve");
    Ok(())
}

#[test]
fn test_docker_schema_two_adapts_only_private_metadata_for_umoci() -> Result {
    use std::io::Write;
    let root = tempfile::tempdir()?;
    let index = fixture(root.path(), "amd64", None)?;
    let source = index["manifests"][0]["digest"]
        .as_str()
        .ok_or("missing source")?;
    let original = root
        .path()
        .join("blobs/sha256")
        .join(source.trim_start_matches("sha256:"));
    let mut manifest: Value = serde_json::from_slice(&fs::read(original)?)?;
    let layer_digest = manifest["layers"][0]["digest"]
        .as_str()
        .ok_or("missing layer")?;
    let layer = fs::read(
        root.path()
            .join("blobs/sha256")
            .join(layer_digest.trim_start_matches("sha256:")),
    )?;
    let mut encoder = GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(&layer)?;
    let gzip = encoder.finish()?;
    let layer = blob(
        root.path(),
        &gzip,
        "application/vnd.docker.image.rootfs.diff.tar.gzip",
    )?;
    manifest["mediaType"] = json!("application/vnd.docker.distribution.manifest.v2+json");
    manifest["config"]["mediaType"] = json!("application/vnd.docker.container.image.v1+json");
    manifest["layers"] = json!([layer]);
    let bytes = serde_json::to_vec(&manifest)?;
    let descriptor = blob(
        root.path(),
        &bytes,
        "application/vnd.docker.distribution.manifest.v2+json",
    )?;
    fs::write(
        root.path().join("index.json"),
        serde_json::to_vec(&json!({"schemaVersion":2,"manifests":[descriptor]}))?,
    )?;
    let verified = VerifiedImage::load(root.path(), None, &ImageLimits::DISK)?;
    let original_identity = verified.manifest.clone();
    verified.select_for_unpack(root.path())?;
    assert_eq!(verified.manifest, original_identity);
    assert_eq!(
        fs::read(
            root.path()
                .join("blobs/sha256")
                .join(original_identity.hex())
        )?,
        bytes
    );
    let private = VerifiedImage::load(root.path(), Some("capsid"), &ImageLimits::DISK)?;
    assert_ne!(private.manifest, original_identity);
    assert_eq!(private.defaults, verified.defaults);
    let normalized: Value = serde_json::from_slice(&fs::read(
        root.path()
            .join("blobs/sha256")
            .join(private.manifest.hex()),
    )?)?;
    assert_eq!(
        normalized["mediaType"],
        "application/vnd.oci.image.manifest.v1+json"
    );
    assert_eq!(
        normalized["config"]["mediaType"],
        "application/vnd.oci.image.config.v1+json"
    );
    assert_eq!(
        normalized["layers"][0]["mediaType"],
        "application/vnd.oci.image.layer.v1.tar+gzip"
    );
    assert_eq!(normalized["layers"][0]["digest"], layer["digest"]);
    Ok(())
}

#[test]
fn test_a_committed_layer_extends_the_selected_image_and_keeps_its_environment() -> Result {
    let root = tempfile::tempdir()?;
    fixture(root.path(), "amd64", None)?;
    let base = VerifiedImage::load(root.path(), None, &ImageLimits::DISK)?;

    let mut archive = tar::Builder::new(Vec::new());
    let mut header = tar::Header::new_ustar();
    header.set_size(7);
    header.set_mode(0o644);
    header.set_cksum();
    archive.append_data(&mut header, "changed", &b"changed"[..])?;
    let bytes = archive.into_inner()?;
    let digest = ContentDigest::of(&bytes);
    let scratch = tempfile::tempdir()?;
    let path = scratch.path().join("layer");
    fs::write(&path, &bytes)?;

    let argv = ["/bin/echo".to_owned(), "again".to_owned()];
    let manifest = extend(
        root.path(),
        None,
        &base.manifest,
        &Layer {
            path: &path,
            digest: &digest,
            bytes: len_u64(bytes.len()),
        },
        Some(&Process {
            argv: &argv,
            working_directory: "/srv",
            user: "1001:1002",
            stop_signal: "SIGTERM".to_owned(),
        }),
    )?;

    let image = VerifiedImage::load(root.path(), None, &ImageLimits::DISK)?;
    assert_eq!(image.manifest, manifest);
    assert_ne!(image.manifest, base.manifest);
    assert_eq!(image.defaults.entrypoint, ["/bin/echo"]);
    assert_eq!(image.defaults.command, ["again"]);
    assert_eq!(image.defaults.working_directory, "/srv");
    assert_eq!(image.defaults.environment["VALUE"], "last=with-equals");
    assert!(!path.exists());
    Ok(())
}
