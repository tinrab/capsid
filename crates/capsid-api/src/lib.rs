mod access;
mod activity;
mod admission;
mod attachments;
mod authorities;
mod buckets;
mod bundles;
mod cache;
mod checkpoints;
mod cluster;
mod commits;
mod control;
mod conversion;
mod datasets;
mod delegations;
mod durables;
mod edge;
mod egress;
mod events;
mod faults;
mod file_links;
mod forks;
mod functions;
mod grants;
mod groups;
mod health;
mod hooks;
mod identity;
mod image_builds;
mod images;
mod instances;
mod issuers;
mod keyring;
mod kinds;
mod kms;
mod layers;
mod ledgers;
mod log_sinks;
mod mcp;
mod metrics;
mod networks;
mod nix_layers;
mod oauth;
mod offsite;
mod oidc;
mod pages;
mod peer;
mod pools;
mod profiles;
mod project_api;
mod projects;
mod rates;
mod registry;
mod registry_logins;
mod relocations;
mod scratch;
mod scripts;
mod secrets;
mod server;
mod sessions;
mod sign_in;
mod ssh;
mod state;
mod tcp;
mod tls;
mod tokens;
mod top;
mod usage;
mod volumes;
mod workloads;
mod workspaces;

pub use control::resume_project;
pub use mcp::Mcp;
pub use server::{Config, bind, serve};
pub(crate) use state::{
    ApiState, Connection, PeerSocket, client_disconnected, octet_stream, proxy_session,
};

pub const UPLOAD_CONCURRENCY: u32 = 2;

#[cfg(test)]
mod testing;

#[cfg(test)]
mod tests;
