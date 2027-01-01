mod conversion;
pub mod diagnostic;
pub mod encoding;
mod enums;
mod error;
pub mod files;
pub mod frame;
mod ids;
pub mod lock_file;
mod newtype;
mod not_found;
mod places;
mod poll;
pub mod procfs;
pub mod random;
pub mod range;
pub mod rates;
mod report;
pub mod retry;
mod schema;
mod scratch;
pub mod silence;
mod sql;
pub mod sync;
pub mod testing;
mod text;
pub mod thread;
pub mod throttle;
pub mod units;

#[cfg(feature = "sql")]
pub use rusqlite;
pub use rustix;
#[cfg(feature = "schema")]
pub use schemars;
pub use uuid;

pub use conversion::{len_u64, millis};
pub use enums::UnknownName;
pub use error::{Categorized, Category, Failure, category_of, find, io_category};
pub use not_found::IgnoreNotFound;
pub use places::{Place, Places};
pub use poll::poll_until;
pub use report::{ErrorReport, Report, truncate};
pub use scratch::Scratch;

// The media type of bytes that say nothing more about themselves.
pub const OCTET_STREAM: &str = "application/octet-stream";

pub fn is_default<T: Default + PartialEq>(value: &T) -> bool {
    *value == T::default()
}

pub fn one<T: From<u8>>() -> T {
    T::from(1)
}
