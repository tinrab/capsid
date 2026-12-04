use std::{ffi::CStr, fs, path::Path, sync::OnceLock};

use capsid_guest::{Error, Result};
use capsid_protocol::boot::{BOOT_FILE, BootConfig, CONTAINER_CHANNEL, CONTAINER_DATA, Platform};
use nix::sys::reboot::{RebootMode, reboot};

static PLATFORM: OnceLock<Platform> = OnceLock::new();

pub(crate) fn boot() -> Result<BootConfig> {
    let config = match capsid_guest::boot::load() {
        Ok(config) if config.platform == Platform::Vm => config,
        Ok(_) => {
            return Err(Error::Invalid("kernel boot configuration is not for a VM"));
        }
        Err(_) => {
            let path = Path::new(CONTAINER_CHANNEL).join(BOOT_FILE);
            let config = BootConfig::decode(&fs::read(path)?)?;
            if config.platform != Platform::Container {
                return Err(Error::Invalid(
                    "container boot configuration is not for a container",
                ));
            }
            config
        }
    };
    PLATFORM
        .set(config.platform)
        .map_err(|_| Error::Conflict("boot configuration was already loaded"))?;
    Ok(config)
}

pub(crate) fn current() -> Platform {
    PLATFORM.get().copied().unwrap_or(Platform::Vm)
}

pub(crate) fn application_root() -> &'static Path {
    Path::new(application_root_c().to_str().unwrap_or("/"))
}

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

pub(crate) fn shutdown() -> Result<()> {
    match current() {
        Platform::Vm => reboot(RebootMode::RB_AUTOBOOT).map(|_| ())?,
        Platform::Container => {}
    }
    Ok(())
}
