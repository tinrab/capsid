mod error;

use std::result;

pub use error::Error;

pub type Result<T, E = Error> = result::Result<T, E>;
