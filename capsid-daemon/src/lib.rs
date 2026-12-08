#[cfg(not(target_os = "linux"))]
compile_error!("Capsid builds for Linux only");

mod actor;
pub mod daemon;
pub mod doctor;
mod helper_process;
pub mod internal;
mod issuers;
mod keyring;
