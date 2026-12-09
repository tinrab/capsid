mod conversion;
pub mod diagnostic;
pub mod encoding;
mod enums;
mod error;
mod files;
mod ids;
mod poll;
mod report;
pub mod sync;
pub mod testing;
pub mod units;

#[cfg(feature = "sql")]
pub use rusqlite;
pub use uuid;

pub use conversion::{len_u64, millis};
pub use enums::UnknownName;
pub use error::{Categorized, Category, Failure, category_of, io_category};
pub use files::IgnoreNotFound;
pub use poll::poll_until;
pub use report::{ErrorReport, Report, truncate};

pub fn is_default<T: Default + PartialEq>(value: &T) -> bool {
    *value == T::default()
}

pub fn one<T: From<u8>>() -> T {
    T::from(1)
}
