use std::{borrow::Cow, error::Error, fmt, io, thread};

use crate::error::{Categorized, Category};

// Joins a thread and turns its panic into an error that names the thread; the
// panic hook has already printed the panic's own message.
pub trait JoinExt<T> {
    fn join_named(self, what: impl Into<Cow<'static, str>>) -> Result<T, Panicked>;
}

#[derive(Debug)]
pub struct Panicked {
    what: Cow<'static, str>,
}

impl<T> JoinExt<T> for thread::JoinHandle<T> {
    fn join_named(self, what: impl Into<Cow<'static, str>>) -> Result<T, Panicked> {
        // no-slop-allow: no-discarded-error -- the panic hook has printed the payload already
        self.join().map_err(|_| Panicked { what: what.into() })
    }
}

impl<T> JoinExt<T> for thread::ScopedJoinHandle<'_, T> {
    fn join_named(self, what: impl Into<Cow<'static, str>>) -> Result<T, Panicked> {
        // no-slop-allow: no-discarded-error -- the panic hook has printed the payload already
        self.join().map_err(|_| Panicked { what: what.into() })
    }
}

impl fmt::Display for Panicked {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{} panicked", self.what)
    }
}

impl Error for Panicked {}

impl Categorized for Panicked {
    fn category(&self) -> Category {
        Category::Internal
    }
}

impl From<Panicked> for io::Error {
    fn from(error: Panicked) -> Self {
        Self::other(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_returned_value_passes_through() {
        let handle = thread::spawn(|| 7);
        assert_eq!(handle.join_named("worker").ok(), Some(7));
    }

    #[test]
    fn test_a_panic_names_the_thread() {
        let result = thread::scope(|scope| {
            scope
                .spawn(|| panic!("expected by this test"))
                .join_named("scoped worker")
        });
        assert_eq!(
            result.err().map(|error| error.to_string()),
            Some("scoped worker panicked".to_owned())
        );
    }
}
