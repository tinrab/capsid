#[cfg(not(target_os = "linux"))]
compile_error!("Capsid builds for Linux only");

mod access;
mod actor;
pub mod api;
pub mod checkpoint;
pub mod cluster;
pub mod daemon;
pub mod doctor;
mod guest;
mod helper_process;
pub mod internal;
pub mod job;
pub mod logs;
pub mod pool;
pub mod recovery;
mod relocation;
mod restart;
pub mod runs;
#[cfg(test)]
mod testing;
pub mod workload;
pub mod workspace;
