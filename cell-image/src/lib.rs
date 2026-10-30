//! OCI content identities and image validation shared by host and builder.

mod archive;
pub mod builder;
mod digest;
pub mod failure;
mod layout;
mod metadata;
pub mod platform;
mod transport;

pub use digest::ContentDigest;

/// The Firecracker release that runs every Cell guest.
pub const FIRECRACKER_VERSION: &str = "1.17.0";
/// The guest machine architecture.
pub const ARCHITECTURE: &str = "x86_64";
pub use layout::{ImageDefaults, ImageError, ImageLimits, VerifiedImage};
pub use transport::unpack_transport;
