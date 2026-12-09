mod digest;
mod error;
pub mod json;
pub(crate) mod validation;

use std::collections::BTreeMap;

pub use digest::{DescriptorSize, Digest, DigestAlgorithm};
pub use error::{Error, Result, ValidationError, ValidationKind};

pub type Extensions = BTreeMap<String, serde_json::Value>;

// The specification writes `{}` for exposed ports and volumes; images in the
// wild sometimes carry keys there, which are kept as extensions but never read.
pub type EmptyObject = Extensions;

pub trait Validate {
    fn validate(&self) -> Result<(), ValidationError>;
}

#[cfg(feature = "distribution")]
pub mod distribution;
#[cfg(feature = "image")]
pub mod image;
