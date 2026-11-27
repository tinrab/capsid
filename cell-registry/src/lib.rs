mod error;
mod image;
mod reference;
mod transport;

pub use error::{Error, Result};
pub use image::{Metadata, ResolvedImage};
pub use reference::RegistryReference;
pub use transport::{Credentials, RegistryClient, RegistryOptions, RegistrySession};
