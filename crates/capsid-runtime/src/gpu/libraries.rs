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

// What OptiX's denoiser reads, beside the libraries on the host and at the one
// place where OptiX looks for it in a sandbox.
pub(crate) const DENOISER: &str = "nvoptix.bin";

pub(crate) const GUEST_DENOISER: &str = "/usr/share/nvidia/nvoptix.bin";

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

// What a program needs to compute and to trace rays with OptiX, without
// graphics and video.
const NAMES: [&str; 15] = [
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
    "libnvidia-rtcore",
    "libnvidia-tileiras",
    "libnvoptix",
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
    let denoiser = [source.join(DENOISER), PathBuf::from(GUEST_DENOISER)]
        .into_iter()
        .find(|path| path.is_file());
    if let Some(denoiser) = denoiser {
        fs::copy(denoiser, staging.path().join(DENOISER))?;
    }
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
