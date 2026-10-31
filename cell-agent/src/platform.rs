//! Where the agent runs, fixed once from the boot configuration.

use std::{ffi::CStr, fs, io, path::Path, sync::OnceLock};

use cell_protocol::boot::{BOOT_FILE, BootConfig, CONTAINER_CHANNEL, CONTAINER_DATA, Platform};
use nix::sys::reboot::{RebootMode, reboot};

static PLATFORM: OnceLock<Platform> = OnceLock::new();

/// Read this boot's configuration and fix the platform for the process.
pub(crate) fn boot() -> io::Result<BootConfig> {
    let cmdline = fs::read_to_string("/proc/cmdline")?;
    let config = match BootConfig::from_kernel_command_line(&cmdline) {
        Ok(config) if config.platform == Platform::Vm => config,
        Ok(_) => {
            return Err(io::Error::other(
                "kernel boot configuration is not for a VM",
            ));
        }
        Err(_) => {
            let config =
                BootConfig::decode(&fs::read(Path::new(CONTAINER_CHANNEL).join(BOOT_FILE))?)?;
            if config.platform != Platform::Container {
                return Err(io::Error::other(
                    "container boot configuration is not for a container",
                ));
            }
            config
        }
    };
    PLATFORM
        .set(config.platform)
        .map_err(|_| io::Error::other("boot configuration was already loaded"))?;
    Ok(config)
}

pub(crate) fn current() -> Platform {
    PLATFORM.get().copied().unwrap_or(Platform::Vm)
}

/// The application's root filesystem as the agent sees it.
pub(crate) fn application_root() -> &'static Path {
    Path::new(application_root_c().to_str().unwrap_or("/"))
}

/// Agent state that survives restarts and that the application does not use.
pub(crate) fn data_root() -> &'static Path {
    match current() {
        Platform::Vm => Path::new("/run/data"),
        Platform::Container => Path::new(CONTAINER_DATA),
    }
}

pub(crate) fn application_root_c() -> &'static CStr {
    match current() {
        Platform::Vm => c"/run/app",
        Platform::Container => c"/",
    }
}

/// End the guest after every process is gone and data is synced.
pub(crate) fn shutdown() -> io::Result<()> {
    match current() {
        Platform::Vm => reboot(RebootMode::RB_AUTOBOOT)
            .map(|_| ())
            .map_err(io::Error::from),
        Platform::Container => Ok(()),
    }
}
