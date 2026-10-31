//! The few contract versions every Cell role and helper shares.
//!
//! All roles, helpers, and the CLI are built from one version of Cell. Each
//! contract accepts exactly its current version; there are no upgrade paths.

/// Messages between controller, worker, and proxy roles.
pub const CLUSTER: u32 = 3;
/// Durable files and records owned by any role.
pub const STATE: u32 = 3;
