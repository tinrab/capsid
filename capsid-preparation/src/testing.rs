use std::{
    fs,
    path::{Path, PathBuf},
};

use capsid_core::{files, testing::Result};
use capsid_model::ARCHITECTURE;
use capsid_protocol::{ContentDigest, builder};
use capsid_runtime::firecracker;

// A guest asset bundle whose files are placeholders, enough for imports to
// pass the asset checks without booting a builder.
pub fn guest_assets(directory: &Path) -> Result<PathBuf> {
    files::private_directory(directory)?;
    let mut artifacts = serde_json::Map::new();
    for name in [
        "vmlinux",
        "builder.ext4",
        "runtime.ext4",
        "capsid-agent",
        "capsid-isolate.oci.tar",
        "buildkit.oci.tar",
    ] {
        let bytes = name.as_bytes();
        fs::write(directory.join(name), bytes)?;
        artifacts.insert(
            name.to_owned(),
            serde_json::json!({
                "path": name,
                "size_bytes": bytes.len(),
                "digest": ContentDigest::of(bytes),
            }),
        );
    }

    let path = directory.join("builder.json");
    let manifest = serde_json::json!({
        "schema_version": builder::BUNDLE_SCHEMA_VERSION,
        "preparer": builder::PREPARER,
        "builder_protocol_version": builder::VERSION,
        "guest_protocol_version": capsid_protocol::VERSION,
        "architecture": ARCHITECTURE,
        "firecracker_version": firecracker::VERSION,
        "artifacts": artifacts,
    });
    fs::write(&path, serde_json::to_vec(&manifest)?)?;
    Ok(path)
}
