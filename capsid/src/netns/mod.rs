mod cleanup;
mod command;
mod daemons;
mod lease;
mod options;
mod policy;
mod preflight;
pub(crate) mod protection;
mod slots;
mod uplink;

use std::path::Path;

use capsid_model::AttemptId;
pub use cleanup::cleanup;
pub(crate) use daemons::{limit_resources, owned_lease};
pub(crate) use lease::PROXY_STOP;
pub use lease::{NetworkLease, NetworkPlan, Uplink};
pub use options::{DEFAULT_DNS_UPSTREAM, NetworkOptions};
pub(crate) use policy::Budget;
pub use policy::blocked_networks;
pub use preflight::{preflight, preflight_private};

use crate::{error::Result, fault};

// A fault-injection point on the way through network setup or teardown.
#[derive(Clone, Copy)]
struct Checkpoint<'a> {
    root: &'a Path,
    attempt: AttemptId,
}

impl Checkpoint<'_> {
    fn reach(self, name: &str) -> Result<()> {
        fault::point(self.root, name, self.attempt)
    }
}
