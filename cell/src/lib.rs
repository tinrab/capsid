//! Local microVM management and host qualification for Cell.

#[cfg(target_os = "linux")]
mod admission;
#[cfg(target_os = "linux")]
pub mod api;
pub mod autoscale;
#[cfg(target_os = "linux")]
pub mod checkpoint;
#[cfg(unix)]
pub mod client;
#[cfg(target_os = "linux")]
pub mod cluster;
pub mod controllers;
#[cfg(target_os = "linux")]
pub mod disk;
pub mod doctor;
pub mod domain;
pub mod drain;
pub mod egress;
pub mod error;
pub mod execution;
pub mod failure;
#[cfg(target_os = "linux")]
mod fault;
#[cfg(target_os = "linux")]
pub mod formatter;
pub mod guest;
#[cfg(target_os = "linux")]
pub mod host;
pub mod image;
pub mod job;
pub mod job_group;
pub mod ledger;
pub mod logs;
#[cfg(target_os = "linux")]
pub(crate) mod management;
#[cfg(target_os = "linux")]
pub mod network;
pub mod node;
mod placement;
pub mod pool;
pub mod ports;
#[cfg(target_os = "linux")]
pub mod preparation;
pub mod private_network;
#[cfg(target_os = "linux")]
pub mod pruning;
#[cfg(target_os = "linux")]
pub mod publication;
#[cfg(target_os = "linux")]
pub mod pull;
#[cfg(target_os = "linux")]
pub mod recovery;
pub mod remote_management;
mod remote_volumes;
pub mod restart;
pub mod retention;
#[cfg(target_os = "linux")]
pub mod runs;
#[cfg(target_os = "linux")]
pub mod runtime;
#[cfg(target_os = "linux")]
pub mod secrets;
#[cfg(target_os = "linux")]
pub mod storage;
pub mod store;
#[cfg(target_os = "linux")]
pub mod supervisor;
pub mod template;
#[cfg(test)]
mod testing;
pub mod versions;
#[cfg(target_os = "linux")]
pub mod volume;
#[cfg(target_os = "linux")]
pub mod volume_jobs;
#[cfg(target_os = "linux")]
pub mod worker;
pub mod workload;
pub mod workspace;
