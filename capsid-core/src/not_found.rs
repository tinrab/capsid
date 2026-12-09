use std::io;

use rustix::io::Errno;

use crate::error::{Categorized, Category};

// Turns a missing file or record into `None`, so that absence is a value and
// every other failure stays an error.
pub trait IgnoreNotFound<T> {
    type Error;

    fn ignore_not_found(self) -> Result<Option<T>, Self::Error>;
}

impl<T> IgnoreNotFound<T> for io::Result<T> {
    type Error = io::Error;

    fn ignore_not_found(self) -> io::Result<Option<T>> {
        match self {
            Ok(value) => Ok(Some(value)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }
}

impl<T> IgnoreNotFound<T> for rustix::io::Result<T> {
    type Error = Errno;

    fn ignore_not_found(self) -> rustix::io::Result<Option<T>> {
        match self {
            Ok(value) => Ok(Some(value)),
            Err(Errno::NOENT) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

impl<T, E: Categorized> IgnoreNotFound<T> for Result<T, E> {
    type Error = E;

    fn ignore_not_found(self) -> Result<Option<T>, E> {
        match self {
            Ok(value) => Ok(Some(value)),
            Err(error) if error.category() == Category::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }
}
