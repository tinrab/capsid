use std::{
    ffi::OsStr,
    fs,
    os::unix::fs::symlink,
    path::{Path, PathBuf},
};

use capsid_core::{IgnoreNotFound as _, Scratch, files};
use capsid_host::StateRoot;

use crate::{Error, Result};

// Where a sandbox finds the driver's libraries.
pub(crate) const GUEST_LIBRARIES: &str = "/.capsid/nvidia";

// Where distributions put them.
const PLACES: [&str; 8] = [
    "/usr/lib/x86_64-linux-gnu",
    "/usr/lib/x86_64-linux-gnu/nvidia/current",
    "/usr/lib/aarch64-linux-gnu",
    "/usr/lib/aarch64-linux-gnu/nvidia/current",
    "/usr/lib64",
    "/usr/lib64/nvidia",
    "/usr/lib",
    "/run/opengl-driver/lib",
];

// What a program needs to compute, without graphics and video.
const NAMES: [&str; 13] = [
    "libcuda",
    "libcudadebugger",
    "libnvidia-allocator",
    "libnvidia-cfg",
    "libnvidia-gpucomp",
    "libnvidia-ml",
    "libnvidia-nvvm",
    "libnvidia-nvvm70",
    "libnvidia-opencl",
    "libnvidia-pkcs11",
    "libnvidia-pkcs11-openssl3",
    "libnvidia-ptxjitcompiler",
    "libnvidia-tileiras",
];

// Copies the driver's libraries to the directory that sandboxes mount. They
// belong to one version of the driver and are copied once.
pub(crate) fn install(state: &StateRoot, driver: &str) -> Result<()> {
    let directory = state.gpu_drivers().join(driver);
    files::private_directory(&state.gpu_drivers())?;
    let _lock = capsid_host::lock_file(&directory.with_added_extension("lock"))?;
    if directory.try_exists()? {
        return Ok(());
    }

    let library = format!("libcuda.so.{driver}");
    let source = PLACES
        .iter()
        .map(Path::new)
        .find(|place| place.join(&library).is_file())
        .ok_or_else(|| {
            Error::unsupported(format!(
                "{library} is in none of the directories where distributions put it"
            ))
        })?;
    let staging = directory.with_added_extension("tmp");
    fs::remove_dir_all(&staging).ignore_not_found()?;
    let staging = Scratch::new(staging);
    copy(source, staging.path())?;
    Ok(staging.persist(&directory)?)
}

// Keeps the links by which programs find a library, such as `libcuda.so.1`.
fn copy(source: &Path, target: &Path) -> Result<()> {
    fs::create_dir(target)?;
    let mut copied: Vec<(PathBuf, String)> = Vec::new();
    for path in capsid_host::sorted_entries(source)? {
        let Some(name) = path.file_name().and_then(OsStr::to_str) else {
            continue;
        };
        if !name
            .split_once(".so")
            .is_some_and(|(library, _)| NAMES.contains(&library))
        {
            continue;
        }

        let Some(file) = fs::canonicalize(&path).ignore_not_found()? else {
            continue;
        };
        if let Some((_, first)) = copied.iter().find(|(known, _)| *known == file) {
            symlink(first, target.join(name))?;
        } else {
            fs::copy(&file, target.join(name))?;
            copied.push((file, name.to_owned()));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_libraries_are_copied_once_and_keep_their_links() -> Result {
        let scratch = tempfile::tempdir()?;
        let (source, target) = (scratch.path().join("source"), scratch.path().join("target"));
        fs::create_dir(&source)?;
        fs::write(source.join("libcuda.so.1.2.3"), "cuda")?;
        symlink("libcuda.so.1.2.3", source.join("libcuda.so.1"))?;
        symlink("libcuda.so.1", source.join("libcuda.so"))?;
        fs::write(source.join("libGLX_nvidia.so.0"), "graphics")?;
        copy(&source, &target)?;
        let names: Vec<_> = capsid_host::sorted_entries(&target)?
            .iter()
            .filter_map(|path| path.file_name().map(OsStr::to_owned))
            .collect();
        assert_eq!(names, ["libcuda.so", "libcuda.so.1", "libcuda.so.1.2.3"]);
        for name in names {
            assert_eq!(fs::read_to_string(target.join(name))?, "cuda");
        }
        Ok(())
    }
}
