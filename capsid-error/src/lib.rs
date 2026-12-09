mod error;
mod image;

use std::result;

pub use error::Error;
pub use image::ImageError;

pub type Result<T, E = Error> = result::Result<T, E>;

#[cfg(test)]
mod tests;
