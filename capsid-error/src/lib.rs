mod error;
mod image;

pub use error::Error;
pub use image::ImageError;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[cfg(test)]
mod tests;
