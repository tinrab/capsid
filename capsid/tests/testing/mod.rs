#![allow(
    dead_code,
    reason = "each test binary uses a different subset of the fixtures"
)]

use std::{
    fs, io,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

// Writes a placeholder `firecracker`, and a `systemctl` that names the root
// control group as the user manager's, into `root/bin` and returns that
// directory. They satisfy host tool selection; no test launches a VM or a unit.
pub(crate) fn tools(root: &Path) -> io::Result<PathBuf> {
    let binaries = root.join("bin");
    fs::create_dir(&binaries)?;
    for (name, content) in [
        ("firecracker", &b"unused tool fixture"[..]),
        ("systemctl", b"#!/bin/sh\necho ControlGroup=/\n"),
    ] {
        let tool = binaries.join(name);
        fs::write(&tool, content)?;
        fs::set_permissions(&tool, fs::Permissions::from_mode(0o755))?;
    }
    Ok(binaries)
}
