mod chain;
mod error;
mod image;
#[cfg(test)]
mod testing;

pub use chain::{find, io_category, leader, retained_category};
pub use error::Error;
pub use image::ImageError;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[cfg(test)]
mod tests;
