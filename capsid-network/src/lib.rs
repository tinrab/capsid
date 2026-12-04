mod cleanup;
mod command;
mod control_addresses;
mod daemons;
mod lease;
mod policy;
mod preflight;
pub mod protection;
mod slots;
mod uplink;

use std::path::Path;

use capsid_model::AttemptId;
pub use cleanup::cleanup;
pub use daemons::{limit_resources, owned_lease};
pub use lease::PROXY_STOP;
pub use lease::{NetworkLease, NetworkPlan, Uplink};
pub use policy::Budget;
pub use preflight::{preflight, preflight_private};

use capsid_error::Result;
use capsid_fault as fault;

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
