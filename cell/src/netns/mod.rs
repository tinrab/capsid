mod cleanup;
mod command;
mod daemons;
mod dns;
mod lease;
mod options;
mod policy;
mod preflight;
mod private_gateway;
pub(crate) mod protection;
mod proxy;
mod slots;
mod uplink;

use std::path::Path;

use cell_model::AttemptId;
pub use cleanup::cleanup;
pub use dns::run_dns;
pub use lease::{NetworkLease, NetworkPlan, Uplink};
pub use options::{DEFAULT_DNS_UPSTREAM, NetworkOptions};
pub(crate) use policy::{Budget, blocked_networks};
pub use preflight::{preflight, preflight_private};
pub use private_gateway::run_gateway;
pub use proxy::run_proxy;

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
