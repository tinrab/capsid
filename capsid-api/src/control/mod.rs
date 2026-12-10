pub(crate) mod access;
pub(crate) mod activity;
pub(crate) mod bundles;
pub(crate) mod checkpoints;
pub(crate) mod cluster;
pub(crate) mod commits;
pub(crate) mod datasets;
pub(crate) mod durables;
pub(crate) mod egress;
pub(crate) mod events;
pub(crate) mod functions;
pub(crate) mod groups;
pub(crate) mod hooks;
pub(crate) mod identity;
pub(crate) mod images;
pub(crate) mod instances;
pub(crate) mod issuers;
pub(crate) mod keyring;
pub(crate) mod ledgers;
pub(crate) mod metrics;
pub(crate) mod networks;
pub(crate) mod pools;
pub(crate) mod profiles;
pub(crate) mod projects;
pub(crate) mod registry_logins;
pub(crate) mod relocations;
pub(crate) mod scripts;
pub(crate) mod secrets;
pub(crate) mod tokens;
pub(crate) mod top;
pub(crate) mod usage;
pub(crate) mod volumes;
pub(crate) mod workloads;
pub(crate) mod workspaces;

#[cfg(test)]
mod tests;

pub use projects::resume as resume_project;
