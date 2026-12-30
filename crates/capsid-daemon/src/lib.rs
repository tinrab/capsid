#[cfg(not(target_os = "linux"))]
compile_error!("Capsid builds for Linux only");

mod actor;
mod addresses;
mod certificates;
mod contacts;
mod conversion;
pub mod daemon;
pub mod doctor;
pub mod host;
pub mod internal;
mod issuers;
mod keyring;
mod network_helper;
mod runtime;

pub use capsid_preparation::BuilderConcurrency;
