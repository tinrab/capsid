#[cfg(not(target_os = "linux"))]
compile_error!("Capsid builds for Linux only");

mod access;
mod acquisition;
pub mod api;
mod attachment;
mod bundle;
pub mod checkpoint;
pub mod cluster;
mod controller;
pub mod daemon;
pub mod doctor;
mod guest;
mod helper_process;
pub mod internal;
pub mod job;
pub mod logs;
pub(crate) mod management;
pub mod pool;
pub mod preparation;
pub mod pruning;
pub(crate) mod publication;
pub mod pull;
pub mod recovery;
mod relocation;
mod restart;
pub mod runs;
pub mod supervisor;
pub mod template;
#[cfg(test)]
mod testing;
mod transfer;
mod volume;
pub mod worker;
pub mod workload;
pub mod workspace;
