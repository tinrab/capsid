mod commits;
mod connection;
mod database;
mod group;
mod load;
mod log;
mod replica;
mod snapshot;
mod status;
mod work;

pub use commits::{Commits, MAX_READ_WAIT};
pub use connection::{ReplicatedConnection, Transaction};
pub use database::registry_path;
pub use load::{FRESH, Loads, Order, Received};
pub use log::{check_bound_epoch, check_recovery_projection, log_path, prepare_join};
pub use replica::{Authority, FIRST_MEMBER, Leadership};
pub use snapshot::{Backup, read_header, restore_snapshot, snapshot_id, write_snapshot};
pub use status::{ControllerRole, ControllerStatus};
pub use work::Changed;

// The controller schema, for tests that build a controller database by hand.
#[cfg(any(test, feature = "testing"))]
pub const CONTROLLER_SCHEMA: &str = database::CONTROLLER;

#[cfg(test)]
mod tests;
