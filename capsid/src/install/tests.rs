use std::{
    collections::BTreeMap,
    fs, io,
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
};

use capsid_core::testing::Result;
use capsid_model::release::{
    ARCHITECTURE, CAPSID, FIRECRACKER, GUEST_ASSETS, JAILER, RELEASE_FILE, RELEASE_SCHEMA, Release,
    ReleaseFile,
};
use capsid_protocol::ContentDigest;
use ruzstd::encoding::{CompressionLevel, compress_to_vec};
use tempfile::TempDir;

use crate::{
    install::{mounts_under, release},
    version,
};

const VERSION: &str = "0.1.0-alpha.4";

// An unpacked release in `root`: the four files every release has, with a
// `release.json` that names them.
fn unpacked(root: &Path) -> Result<Release> {
    let mut files = BTreeMap::new();
    for (path, executable) in [
        (CAPSID, true),
        (FIRECRACKER, true),
        (JAILER, true),
        (GUEST_ASSETS, false),
    ] {
        let full = root.join(path);
        fs::create_dir_all(full.parent().ok_or("no parent")?)?;
        fs::write(&full, path.as_bytes())?;
        let mode = if executable { 0o755 } else { 0o644 };
        fs::set_permissions(&full, fs::Permissions::from_mode(mode))?;
        files.insert(
            path.to_owned(),
            ReleaseFile {
                digest: ContentDigest::of(path.as_bytes()),
                size_bytes: path.len().try_into()?,
                executable,
            },
        );
    }
    let release = Release {
        schema_version: RELEASE_SCHEMA,
        version: VERSION.to_owned(),
        architecture: ARCHITECTURE.to_owned(),
        formats: version::formats(),
        files,
    };
    fs::write(root.join(RELEASE_FILE), serde_json::to_vec(&release)?)?;
    Ok(release)
}

// The release in `root` as `release.py` packs it: a zstd tar whose entries sit
// under `capsid-VERSION/`.
fn archive(root: &Path) -> Result<Vec<u8>> {
    let mut builder = tar::Builder::new(Vec::new());
    builder.append_dir_all(format!("capsid-{VERSION}"), root)?;
    let tar = builder.into_inner()?;
    Ok(compress_to_vec(tar.as_slice(), CompressionLevel::Fastest))
}

#[test]
fn test_a_received_archive_with_a_changed_file_is_not_kept() -> Result {
    let source = TempDir::new()?;
    let releases = TempDir::new()?;
    unpacked(source.path())?;
    fs::write(source.path().join(CAPSID), b"bin/capsix")?;
    let archive = archive(source.path())?;
    assert!(release::receive(archive.as_slice(), releases.path()).is_err());
    assert_eq!(fs::read_dir(releases.path())?.count(), 0);
    Ok(())
}

#[test]
#[ignore = "requires the sweep test, which starts it"]
fn test_waits_for_its_input_to_close() -> Result {
    io::stdin().read_line(&mut String::new())?;
    Ok(())
}

#[test]
fn test_archive_paths_stay_inside_the_release() -> Result {
    assert_eq!(release::inside(Path::new("capsid-1"))?, None);
    assert_eq!(
        release::inside(Path::new("capsid-1/bin/capsid"))?,
        Some(PathBuf::from("bin/capsid"))
    );
    for name in [
        "capsid-1/../etc/passwd",
        "/capsid-1/bin",
        "./bin",
        "capsid-1/bin/..",
    ] {
        assert!(release::inside(Path::new(name)).is_err(), "{name}");
    }
    Ok(())
}

#[test]
fn test_a_purge_finds_mounts_under_the_state() {
    let mountinfo = "\
22 1 8:1 / / rw - ext4 /dev/sda1 rw
40 22 0:50 / /var/lib/capsid/jail/a rw - tmpfs tmpfs rw
41 22 0:51 / /var/lib/capsid-workers rw - tmpfs tmpfs rw
42 22 0:52 / /var/lib/capsid-worker rw - tmpfs tmpfs rw
";
    assert_eq!(
        mounts_under(mountinfo, &["/var/lib/capsid", "/var/lib/capsid-worker"]),
        ["/var/lib/capsid/jail/a", "/var/lib/capsid-worker"]
    );
}
