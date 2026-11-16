mod archive;
pub mod builder;
mod digest;
pub mod failure;
mod layout;
mod metadata;
pub mod platform;
mod transport;

pub use digest::ContentDigest;

pub const FIRECRACKER_VERSION: &str = "1.17.0";

pub const ARCHITECTURE: &str = "x86_64";

pub use layout::{ImageDefaults, ImageError, ImageLimits, VerifiedImage};
pub use transport::unpack_transport;
