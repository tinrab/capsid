#![allow(
    dead_code,
    reason = "each test binary uses a different subset of the fixtures"
)]

use std::{
    error::Error,
    fs, io,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

pub(crate) type Result<T = (), E = Box<dyn Error>> = std::result::Result<T, E>;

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
