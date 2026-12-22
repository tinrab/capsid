// Where an installed host keeps Capsid. `cluster up` probes these paths, so
// they are fixed rather than chosen per host.
pub(crate) const RELEASES: &str = "/opt/capsid/releases";

pub(crate) const CURRENT: &str = "/opt/capsid/current";

pub(crate) const OPT: &str = "/opt/capsid";

pub(crate) const COMMAND_LINK: &str = "/usr/local/bin/capsid";

pub(crate) const ETC: &str = "/etc/capsid";

pub(crate) const SEAL_FILE: &str = "/etc/capsid/seal.key";

pub(crate) const HOST_RECORD: &str = "/etc/capsid/host.json";

pub(crate) const UNITS: &str = "/etc/systemd/system";

pub(crate) const CONTROLLER_UNIT: &str = "capsid.service";

pub(crate) const WORKER_UNIT: &str = "capsid-worker.service";

pub(crate) const CONTROLLER_STATE: &str = "/var/lib/capsid";

pub(crate) const WORKER_STATE: &str = "/var/lib/capsid-worker";

// Where `capsid doctor` measures free space: the state directories' disk.
pub(crate) const STORAGE: &str = "/var/lib";

pub(crate) const FORWARDING: &str = "/etc/sysctl.d/90-capsid.conf";

// The paths of the current release that units and checks name.
pub(crate) const CURRENT_CAPSID: &str = "/opt/capsid/current/bin/capsid";

pub(crate) const CURRENT_BIN: &str = "/opt/capsid/current/bin";

pub(crate) const CURRENT_GUEST_ASSETS: &str = "/opt/capsid/current/guest/builder.json";

pub(crate) const SYSTEM_PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";
