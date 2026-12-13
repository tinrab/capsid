#![allow(
    dead_code,
    reason = "each test binary uses a different subset of the fixtures"
)]

use std::{
    fs, io,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

use capsid_model::ARCHITECTURE;
use capsid_protocol::{ContentDigest, builder};
use capsid_runtime::firecracker;

// Writes placeholder `firecracker` and `jailer` executables into `root/bin` and
// returns that directory. They satisfy host tool selection; no test launches a VM.
pub(crate) fn tools(root: &Path) -> io::Result<PathBuf> {
    let binaries = root.join("bin");
    fs::create_dir(&binaries)?;
    for name in ["firecracker", "jailer"] {
        let tool = binaries.join(name);
        fs::write(&tool, b"unused tool fixture")?;
        fs::set_permissions(&tool, fs::Permissions::from_mode(0o755))?;
    }
    Ok(binaries)
}

// Writes a guest asset bundle of placeholder files and returns its manifest.
// The daemon checks their digests but boots nothing from them.
pub(crate) fn guest_assets(root: &Path) -> io::Result<PathBuf> {
    let directory = root.join("assets");
    fs::create_dir(&directory)?;
    let mut artifacts = serde_json::Map::new();
    for name in [
        "vmlinux",
        "builder.ext4",
        "runtime.ext4",
        "capsid-agent",
        "capsid-isolate.oci.tar",
        "buildkit.oci.tar",
    ] {
        let bytes = format!("placeholder {name}");
        fs::write(directory.join(name), &bytes)?;
        artifacts.insert(
            name.to_owned(),
            serde_json::json!({
                "path": name,
                "digest": ContentDigest::of(bytes.as_bytes()),
                "size_bytes": bytes.len(),
            }),
        );
    }
    let manifest = directory.join("builder.json");
    let contents = serde_json::json!({
        "schema_version": builder::BUNDLE_SCHEMA_VERSION,
        "guest_protocol_version": capsid_protocol::VERSION,
        "builder_protocol_version": builder::VERSION,
        "preparer": builder::PREPARER,
        "architecture": ARCHITECTURE,
        "firecracker_version": firecracker::VERSION,
        "artifacts": artifacts,
    });
    fs::write(&manifest, contents.to_string())?;
    Ok(manifest)
}
