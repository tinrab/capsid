mod archive;
mod defaults;
mod error;
mod layout;
mod limits;
mod metadata;
pub mod platform;
pub mod selection;
#[cfg(test)]
mod testing;
mod transport;

pub use error::{Error, Result};
pub use layout::VerifiedImage;
pub use limits::{
    ImageLimits, MAX_DOCUMENT_BYTES, MAX_INDEX_DEPTH, MAX_INDEX_DESCRIPTORS, MAX_SOURCE_BYTES,
};
pub use transport::{pack_layout, unpack_transport};
