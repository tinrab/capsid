use std::{
    ffi::{CStr, OsStr},
    fs,
    os::unix::ffi::OsStrExt as _,
    path::Path,
    sync::OnceLock,
};

use capsid_guest::{Error, Result, boot};
use capsid_protocol::boot::{
    BOOT_FILE, BootConfig, CONTAINER_CHANNEL, CONTAINER_DATA, CONTAINER_UPPER, Platform,
};
use nix::sys::reboot::{RebootMode, reboot};

// Agent state on the private disk, outside the application's view.
pub(crate) const COPY_STATE: &str = ".capsid-copy";

pub(crate) const IDENTITY_STATE: &str = ".capsid-identity";

const VM_APPLICATION_ROOT: &CStr = c"/run/app";

const CONTAINER_APPLICATION_ROOT: &CStr = c"/";

static PLATFORM: OnceLock<Platform> = OnceLock::new();

pub(crate) fn boot() -> Result<BootConfig> {
    let config = match boot::load() {
        Ok(config) if config.platform == Platform::Vm => config,
        Ok(_) => {
            return Err(Error::invalid("kernel boot configuration is not for a VM"));
        }
        Err(_) => {
            let path = Path::new(CONTAINER_CHANNEL).join(BOOT_FILE);
            let config = BootConfig::decode(&fs::read(path)?)?;
            if config.platform == Platform::Vm {
                return Err(Error::invalid(
                    "the boot configuration in the channel directory is for a VM",
                ));
            }
            config
        }
    };
    PLATFORM
        .set(config.platform)
        .map_err(|_| Error::conflict("boot configuration was already loaded"))?;
    Ok(config)
}

pub(crate) fn current() -> Platform {
    PLATFORM.get().copied().unwrap_or(Platform::Vm)
}

pub(crate) fn application_root() -> &'static Path {
    Path::new(OsStr::from_bytes(application_root_c().to_bytes()))
}

pub(crate) fn data_root() -> &'static Path {
    match current() {
        Platform::Vm => Path::new("/run/data"),
        Platform::Container | Platform::Gvisor | Platform::Host => Path::new(CONTAINER_DATA),
    }
}

// The overlay's upper directory: what the application changed on top of its
// image. Docker and the host runtime show none to the agent.
pub(crate) fn upper_directory() -> Option<&'static Path> {
    match current() {
        Platform::Vm => Some(Path::new("/run/data/upper")),
        Platform::Gvisor => Some(Path::new(CONTAINER_UPPER)),
        Platform::Container | Platform::Host => None,
    }
}

pub(crate) fn application_root_c() -> &'static CStr {
    match current() {
        Platform::Vm => VM_APPLICATION_ROOT,
        Platform::Container | Platform::Gvisor | Platform::Host => CONTAINER_APPLICATION_ROOT,
    }
}

pub(crate) fn shutdown() -> Result<()> {
    match current() {
        Platform::Vm => reboot(RebootMode::RB_AUTOBOOT).map(|_| ())?,
        Platform::Container | Platform::Gvisor | Platform::Host => {}
    }
    Ok(())
}
