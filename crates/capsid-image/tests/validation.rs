use std::{
    fs,
    io::{self, Read, Write},
    path::Path,
};

use capsid_core::{len_u64, testing::Result};
use capsid_image::{
    Addition, Archive, Blobs, Process, check, extend, select_from_layout, unpack_transport,
    write_layout,
};
use capsid_model::image::ObjectSpec;
use capsid_protocol::ContentDigest;
use flate2::write::GzEncoder;
use serde_json::{Value, json};

const OCI_MANIFEST: &str = "application/vnd.oci.image.manifest.v1+json";

const DOCKER_MANIFEST: &str = "application/vnd.docker.distribution.manifest.v2+json";

fn blob(root: &Path, bytes: &[u8], media: &str) -> Result<Value> {
    let digest = ContentDigest::of(bytes);
    let blobs = Blobs::of_layout(root);
    fs::create_dir_all(blobs.directory())?;
    fs::write(blobs.path(&digest), bytes)?;
    Ok(json!({"mediaType": media, "digest": digest, "size": bytes.len()}))
}

fn tar_of(name: &str, content: &[u8]) -> Result<Vec<u8>> {
    let mut archive = tar::Builder::new(Vec::new());
    let mut header = tar::Header::new_ustar();
    header.set_size(len_u64(content.len()));
    header.set_mode(0o644);
    header.set_cksum();
    archive.append_data(&mut header, name, content)?;
    Ok(archive.into_inner()?)
}

fn write_index(root: &Path, manifest: &Value) -> Result {
    let index = json!({"schemaVersion": 2, "manifests": [manifest]});
    fs::write(root.join("index.json"), serde_json::to_vec(&index)?)?;
    fs::write(root.join("oci-layout"), r#"{"imageLayoutVersion":"1.0.0"}"#)?;
    Ok(())
}

// An image of one layer, whose configuration names `diff_id` if it is given.
fn fixture(root: &Path, diff_id: Option<&str>) -> Result<ContentDigest> {
    let tar = tar_of("message", b"works")?;
    let tar_digest = ContentDigest::of(&tar).to_string();
    let layer = blob(root, &tar, "application/vnd.oci.image.layer.v1.tar")?;
    let config = json!({
        "architecture": "amd64",
        "os": "linux",
        "config": {
            "Entrypoint": ["/bin/echo"],
            "Cmd": ["works"],
            "Env": ["VALUE=old", "VALUE=last=with-equals"],
            "User": "1001:1002",
            "WorkingDir": "/workspace",
            "StopSignal": "SIGUSR1",
        },
        "rootfs": {"type": "layers", "diff_ids": [diff_id.unwrap_or(&tar_digest)]},
    });
    let config = blob(
        root,
        &serde_json::to_vec(&config)?,
        "application/vnd.oci.image.config.v1+json",
    )?;
    let manifest = json!({"schemaVersion": 2, "config": config, "layers": [layer]});
    let manifest = blob(root, &serde_json::to_vec(&manifest)?, OCI_MANIFEST)?;
    write_index(root, &manifest)?;
    Ok(select_from_layout(root, None)?)
}

#[test]
fn test_reads_an_image_and_keeps_its_process() -> Result {
    let root = tempfile::tempdir()?;
    let id = fixture(root.path(), None)?;
    let blobs = Blobs::of_layout(root.path());
    let image = check(&blobs, &id, &[])?;
    assert_eq!(image.id(), &id);
    assert_eq!(image.files(), 1);
    assert_eq!(image.defaults.argv(), ["/bin/echo", "works"]);
    assert_eq!(image.defaults.environment["VALUE"], "last=with-equals");
    assert_eq!(image.defaults.user, "1001:1002");
    assert_eq!(image.defaults.working_directory, "/workspace");
    assert_eq!(image.defaults.stop_signal, "SIGUSR1");

    // A layer that was read before isn't needed again.
    fs::remove_file(blobs.path(&image.layers[0].blob.digest))?;
    assert!(check(&blobs, &id, &[]).is_err());
    assert_eq!(check(&blobs, &id, &image.layers)?, image);
    Ok(())
}

#[test]
fn test_content_that_differs_from_its_digests_is_refused() -> Result {
    let root = tempfile::tempdir()?;
    let blobs = Blobs::of_layout(root.path());
    let id = fixture(root.path(), None)?;
    let image = check(&blobs, &id, &[])?;
    fs::write(blobs.path(&image.layers[0].blob.digest), b"changed")?;
    assert!(check(&blobs, &id, &[]).is_err());

    let wrong = format!("sha256:{}", "0".repeat(64));
    let id = fixture(root.path(), Some(&wrong))?;
    assert!(
        check(&blobs, &id, &image.layers)
            .is_err_and(|error| error.to_string().contains("configuration"))
    );
    Ok(())
}

#[test]
fn test_transport_links_cannot_write_outside_its_layout() -> Result {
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
    let layout = temporary.path().join("layout");
    assert!(unpack_transport(bytes.as_slice(), &layout).is_err());
    assert_eq!(fs::read(outside)?, b"preserve");
    Ok(())
}

#[test]
fn test_an_image_of_docker_is_laid_out_with_oci_media_types() -> Result {
    let root = tempfile::tempdir()?;
    let blobs = Blobs::of_layout(root.path());
    let id = fixture(root.path(), None)?;
    let mut manifest: Value = serde_json::from_slice(&fs::read(blobs.path(&id))?)?;
    let mut encoder = GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(&tar_of("message", b"works")?)?;
    let layer = blob(
        root.path(),
        &encoder.finish()?,
        "application/vnd.docker.image.rootfs.diff.tar.gzip",
    )?;
    manifest["mediaType"] = json!(DOCKER_MANIFEST);
    manifest["config"]["mediaType"] = json!("application/vnd.docker.container.image.v1+json");
    manifest["layers"] = json!([layer]);
    let bytes = serde_json::to_vec(&manifest)?;
    blob(root.path(), &bytes, DOCKER_MANIFEST)?;
    let id = ContentDigest::of(&bytes);
    let image = check(&blobs, &id, &[])?;

    let layout = root.path().join("layout");
    write_layout(&blobs, &id, &layout, "capsid")?;
    let adapted = select_from_layout(&layout, Some("capsid"))?;
    assert_ne!(adapted, id);
    let laid_out = check(&Blobs::of_layout(&layout), &adapted, &[])?;
    assert_eq!(laid_out.layers, image.layers);
    let adapted: Value =
        serde_json::from_slice(&fs::read(Blobs::of_layout(&layout).path(&adapted))?)?;
    assert_eq!(adapted["mediaType"], OCI_MANIFEST);
    assert_eq!(
        adapted["layers"][0]["mediaType"],
        "application/vnd.oci.image.layer.v1.tar+gzip"
    );
    Ok(())
}

#[test]
fn test_a_committed_layer_extends_an_image_that_exports_the_same_each_time() -> Result {
    let root = tempfile::tempdir()?;
    let blobs = Blobs::of_layout(root.path());
    let base = fixture(root.path(), None)?;
    let bytes = tar_of("changed", b"changed")?;
    let layer = ObjectSpec {
        digest: ContentDigest::of(&bytes),
        bytes: len_u64(bytes.len()),
    };
    fs::write(blobs.path(&layer.digest), &bytes)?;
    let argv = ["/bin/echo".to_owned(), "again".to_owned()];
    let addition = Addition {
        layer: &layer,
        created_by: "touch changed",
        process: Some(Process {
            argv: &argv,
            working_directory: "/srv",
            user: "1001:1002",
            stop_signal: "SIGTERM",
        }),
    };
    let id = extend(&blobs, &base, &addition, &blobs)?;
    let image = check(&blobs, &id, &[])?;
    assert_ne!(id, base);
    assert_eq!(image.layers.len(), 2);
    assert_eq!(image.defaults.entrypoint, ["/bin/echo"]);
    assert_eq!(image.defaults.command, ["again"]);
    assert_eq!(image.defaults.working_directory, "/srv");
    assert_eq!(image.defaults.environment["VALUE"], "last=with-equals");

    let mut exported = [Vec::new(), Vec::new()];
    for export in &mut exported {
        let mut archive = Archive::of_image(&blobs, &id)?;
        let length = archive.length();
        archive.read_to_end(export)?;
        assert_eq!(len_u64(export.len()), length);
    }
    assert_eq!(exported[0], exported[1]);
    let layout = root.path().join("exported");
    unpack_transport(exported[0].as_slice(), &layout)?;
    assert_eq!(select_from_layout(&layout, None)?, id);
    assert_eq!(check(&Blobs::of_layout(&layout), &id, &[])?, image);
    Ok(())
}
