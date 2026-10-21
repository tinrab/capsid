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
pub use layout::{ImageDefaults, ImageError, ImageLimits, VerifiedImage};
pub use transport::unpack_transport;
