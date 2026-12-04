#[cfg(not(target_os = "linux"))]
compile_error!("Capsid builds for Linux only");

mod access;
mod actor;
pub mod api;
pub mod cluster;
pub mod daemon;
pub mod doctor;
mod helper_process;
pub mod internal;
#[cfg(test)]
mod testing;
