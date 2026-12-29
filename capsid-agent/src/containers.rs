use std::{ffi::CString, fs, io, path::Path};

use capsid_guest::{Error, Result};
use capsid_protocol::boot::{CONTAINERS_DIRECTORY, Platform};
use rustix::mount::{MountFlags, mount};

use crate::{platform, volumes};

const CGROUPS: &str = "sys/fs/cgroup";

// gVisor has version 1 only. These are the controllers that runc can't do
// without.
const CONTROLLERS: [&str; 4] = ["cpu", "devices", "memory", "pids"];

// Mounts what an application needs to run containers of its own: the cgroups,
// and on a VM the directory for them, which gVisor has mounted already.
pub(crate) fn prepare() -> Result<()> {
    let cgroups = platform::application_root().join(CGROUPS);
    let flags = MountFlags::NODEV | MountFlags::NOSUID | MountFlags::NOEXEC;
    match platform::current() {
        Platform::Vm => {
            mount("cgroup2", &cgroups, "cgroup2", flags, None)?;
            let kept = platform::data_root().join("containers");
            fs::create_dir_all(&kept)?;
            volumes::bind(&kept, CONTAINERS_DIRECTORY)
        }
        Platform::Gvisor => {
            mount("tmpfs", &cgroups, "tmpfs", flags, None)?;
            for controller in CONTROLLERS {
                mount_controller(&cgroups.join(controller), controller, flags)?;
            }
            Ok(())
        }
        Platform::Container | Platform::Host => Err(Error::unsupported(
            "only a VM or a gVisor sandbox can run containers of its own",
        )),
    }
}

fn mount_controller(directory: &Path, controller: &str, flags: MountFlags) -> Result<()> {
    fs::create_dir(directory)?;
    let options = CString::new(controller).map_err(io::Error::from)?;
    Ok(mount(
        "cgroup",
        directory,
        "cgroup",
        flags,
        options.as_c_str(),
    )?)
}
