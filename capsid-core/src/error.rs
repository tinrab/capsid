use std::{borrow::Cow, error::Error as StdError, fmt, io, iter};

use serde::{Deserialize, Serialize};

use crate::named_enum;

// What kind of failure an error is, which decides its HTTP status, its
// `io::ErrorKind`, and whether a retry can help.
named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Category {
        NotFound = "not_found",
        Conflict = "conflict",
        // A condition of the request, such as `If-Match`, does not hold.
        PreconditionFailed = "precondition_failed",
        Busy = "busy",
        QuotaExceeded = "quota_exceeded",
        StorageFull = "storage_full",
        InvalidInput = "invalid_input",
        PermissionDenied = "permission_denied",
        Unauthenticated = "unauthenticated",
        TimedOut = "timed_out",
        Unsupported = "unsupported",
        Internal = "internal",
    }
}

impl Category {
    pub fn is_terminal_startup_rejection(self) -> bool {
        matches!(
            self,
            Self::PermissionDenied
                | Self::InvalidInput
                | Self::Conflict
                | Self::NotFound
                | Self::QuotaExceeded
        )
    }

    pub fn status(self) -> u16 {
        match self {
            Self::InvalidInput => 400,
            Self::Unauthenticated => 401,
            Self::PermissionDenied => 403,
            Self::NotFound => 404,
            Self::Conflict => 409,
            Self::PreconditionFailed => 412,
            Self::QuotaExceeded => 429,
            Self::Internal => 500,
            Self::Unsupported => 501,
            Self::Busy => 503,
            Self::TimedOut => 504,
            Self::StorageFull => 507,
        }
    }

    pub fn from_status(status: u16) -> Self {
        match status {
            400 | 411 | 413 | 415 | 422 => Self::InvalidInput,
            401 => Self::Unauthenticated,
            403 => Self::PermissionDenied,
            404 => Self::NotFound,
            409 => Self::Conflict,
            412 => Self::PreconditionFailed,
            429 => Self::QuotaExceeded,
            501 => Self::Unsupported,
            421 | 503 => Self::Busy,
            408 | 504 => Self::TimedOut,
            507 => Self::StorageFull,
            _ => Self::Internal,
        }
    }

    pub fn io_kind(self) -> io::ErrorKind {
        match self {
            Self::NotFound => io::ErrorKind::NotFound,
            Self::Conflict => io::ErrorKind::AlreadyExists,
            Self::Busy => io::ErrorKind::WouldBlock,
            Self::QuotaExceeded => io::ErrorKind::QuotaExceeded,
            Self::StorageFull => io::ErrorKind::StorageFull,
            Self::InvalidInput => io::ErrorKind::InvalidInput,
            Self::PermissionDenied | Self::Unauthenticated => io::ErrorKind::PermissionDenied,
            Self::TimedOut => io::ErrorKind::TimedOut,
            Self::Unsupported => io::ErrorKind::Unsupported,
            Self::PreconditionFailed | Self::Internal => io::ErrorKind::Other,
        }
    }

    fn from_io_kind(kind: io::ErrorKind) -> Self {
        match kind {
            io::ErrorKind::NotFound => Self::NotFound,
            io::ErrorKind::AlreadyExists => Self::Conflict,
            io::ErrorKind::WouldBlock => Self::Busy,
            io::ErrorKind::QuotaExceeded => Self::QuotaExceeded,
            io::ErrorKind::StorageFull => Self::StorageFull,
            io::ErrorKind::InvalidInput | io::ErrorKind::InvalidData => Self::InvalidInput,
            io::ErrorKind::PermissionDenied => Self::PermissionDenied,
            io::ErrorKind::TimedOut => Self::TimedOut,
            io::ErrorKind::Unsupported => Self::Unsupported,
            _ => Self::Internal,
        }
    }
}

// An error that knows its category, so generic code such as
// `IgnoreNotFound` can classify it.
pub trait Categorized {
    fn category(&self) -> Category;
}

const MAX_CHAIN_DEPTH: usize = 16;

// A failure with a category and a message, optionally caused by another
// error; every crate error holds one for the failures that have no typed
// variant of their own.
#[derive(Debug)]
pub struct Failure {
    category: Category,

    message: Cow<'static, str>,

    source: Option<Box<dyn StdError + Send + Sync>>,
}

impl Failure {
    pub fn new(category: Category, message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            category,
            message: message.into(),
            source: None,
        }
    }

    // A failure that stands for a typed error, with its category and message,
    // where only a type-erased error can pass.
    pub fn wrap<E: Categorized + StdError + Send + Sync + 'static>(error: E) -> Self {
        Self::new(error.category(), error.to_string()).with_source(error)
    }

    pub fn with_source(mut self, source: impl Into<Box<dyn StdError + Send + Sync>>) -> Self {
        self.source = Some(source.into());
        self
    }

    pub fn category(&self) -> Category {
        self.category
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    // An I/O error whose kind matches the category and that keeps the
    // category for `category_of` on the other side of an `io::Result` API.
    pub fn into_io(self) -> io::Error {
        io::Error::new(self.category.io_kind(), self)
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl StdError for Failure {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.source
            .as_deref()
            .map(|source| source as &(dyn StdError + 'static))
    }
}

impl Categorized for Failure {
    fn category(&self) -> Category {
        self.category
    }
}

// The errors of a chain, stepping into the error an `io::Error` wraps, which
// `io::Error::source` skips.
fn chain<'a>(
    error: &'a (dyn StdError + 'static),
) -> impl Iterator<Item = &'a (dyn StdError + 'static)> {
    iter::successors(Some(error), |&error| {
        match error.downcast_ref::<io::Error>() {
            Some(io) => io.get_ref().map(|inner| inner as &(dyn StdError + 'static)),
            None => error.source(),
        }
    })
    .take(MAX_CHAIN_DEPTH)
}

// The first error of type `T` in a chain; a typed error's transparent
// variants hide what they wrap, so match those before calling this.
pub fn find<'a, T: StdError + 'static>(error: &'a (dyn StdError + 'static)) -> Option<&'a T> {
    chain(error).find_map(|error| error.downcast_ref::<T>())
}

// The category of a type-erased error: the first `Failure` in its chain, or
// else the kind of the innermost I/O error that wraps nothing.
pub fn category_of(error: &(dyn StdError + 'static)) -> Option<Category> {
    let mut fallback = None;
    for error in chain(error) {
        if let Some(failure) = error.downcast_ref::<Failure>() {
            return Some(failure.category);
        }

        if let Some(io) = error.downcast_ref::<io::Error>() {
            let category = Category::from_io_kind(io.kind());
            if io.get_ref().is_none() {
                return Some(category);
            }

            fallback = Some(category);
        }
    }
    fallback
}

pub fn io_category(error: &io::Error) -> Category {
    category_of(error).unwrap_or(Category::Internal)
}

// Declares the constructors every crate error shares, for an enum with a
// `Failure(capsid_core::Failure)` variant and a `category(&self)` method. An
// enum with no `Io(io::Error)` variant says `failure_constructors!(no Io)`.
#[macro_export]
macro_rules! failure_constructors {
    () => {
        $crate::failure_constructors!(pub);
    };
    (no Io) => {
        $crate::failure_constructors!(@shared pub);

        pub fn into_io(self) -> ::std::io::Error {
            match self {
                Self::Failure(failure) => failure.into_io(),
                error => $crate::Failure::wrap(error).into_io(),
            }
        }
    };
    (@shared $vis:vis) => {
        $vis fn failure(
            category: $crate::Category,
            message: impl ::core::convert::Into<::std::borrow::Cow<'static, str>>,
        ) -> Self {
            Self::Failure($crate::Failure::new(category, message))
        }

        $vis fn invalid(
            message: impl ::core::convert::Into<::std::borrow::Cow<'static, str>>,
        ) -> Self {
            Self::failure($crate::Category::InvalidInput, message)
        }

        $vis fn not_found(
            message: impl ::core::convert::Into<::std::borrow::Cow<'static, str>>,
        ) -> Self {
            Self::failure($crate::Category::NotFound, message)
        }

        $vis fn conflict(
            message: impl ::core::convert::Into<::std::borrow::Cow<'static, str>>,
        ) -> Self {
            Self::failure($crate::Category::Conflict, message)
        }

        $vis fn denied(
            message: impl ::core::convert::Into<::std::borrow::Cow<'static, str>>,
        ) -> Self {
            Self::failure($crate::Category::PermissionDenied, message)
        }

        $vis fn unauthenticated(
            message: impl ::core::convert::Into<::std::borrow::Cow<'static, str>>,
        ) -> Self {
            Self::failure($crate::Category::Unauthenticated, message)
        }

        $vis fn precondition_failed(
            message: impl ::core::convert::Into<::std::borrow::Cow<'static, str>>,
        ) -> Self {
            Self::failure($crate::Category::PreconditionFailed, message)
        }

        $vis fn busy(message: impl ::core::convert::Into<::std::borrow::Cow<'static, str>>) -> Self {
            Self::failure($crate::Category::Busy, message)
        }

        $vis fn quota_exceeded(
            message: impl ::core::convert::Into<::std::borrow::Cow<'static, str>>,
        ) -> Self {
            Self::failure($crate::Category::QuotaExceeded, message)
        }

        $vis fn storage_full(
            message: impl ::core::convert::Into<::std::borrow::Cow<'static, str>>,
        ) -> Self {
            Self::failure($crate::Category::StorageFull, message)
        }

        $vis fn timed_out(
            message: impl ::core::convert::Into<::std::borrow::Cow<'static, str>>,
        ) -> Self {
            Self::failure($crate::Category::TimedOut, message)
        }

        $vis fn unsupported(
            message: impl ::core::convert::Into<::std::borrow::Cow<'static, str>>,
        ) -> Self {
            Self::failure($crate::Category::Unsupported, message)
        }

        // Stored state that is missing or does not parse.
        $vis fn corrupt(
            message: impl ::core::convert::Into<::std::borrow::Cow<'static, str>>,
        ) -> Self {
            Self::failure($crate::Category::Internal, message)
        }

        $vis fn internal(
            message: impl ::core::convert::Into<::std::borrow::Cow<'static, str>>,
        ) -> Self {
            Self::failure($crate::Category::Internal, message)
        }

        // A peer's reply that doesn't belong to the request it was sent.
        $vis fn unexpected_reply(who: impl ::core::fmt::Display) -> Self {
            Self::internal(::std::format!("{who} gave an unexpected reply"))
        }

        $vis fn out_of_range(name: &str) -> Self {
            Self::internal(::std::format!("{name} is out of range"))
        }

        // Keeps the category and adds the cause; an error that is not a
        // failure yet becomes one whose message is its own report.
        $vis fn with_source(
            self,
            source: impl ::core::convert::Into<
                ::std::boxed::Box<
                    dyn ::std::error::Error + ::core::marker::Send + ::core::marker::Sync,
                >,
            >,
        ) -> Self {
            match self {
                Self::Failure(failure) => Self::Failure(failure.with_source(source)),
                error => {
                    let category = error.category();
                    let message = $crate::ErrorReport::report(&error).to_string();
                    Self::Failure($crate::Failure::new(category, message).with_source(source))
                }
            }
        }

        $vis fn is_not_found(&self) -> bool {
            self.category() == $crate::Category::NotFound
        }

        $vis fn is_busy(&self) -> bool {
            self.category() == $crate::Category::Busy
        }

        // Whether a later attempt may succeed although nobody changes the
        // request: the target was busy, had no room, or was over its quota.
        $vis fn is_temporary_refusal(&self) -> bool {
            ::core::matches!(
                self.category(),
                $crate::Category::Busy | $crate::Category::QuotaExceeded
            )
        }
    };
    ($vis:vis) => {
        $crate::failure_constructors!(@shared $vis);

        // An I/O error that keeps the category for `category_of` on the other
        // side of an `io::Result` API.
        $vis fn into_io(self) -> ::std::io::Error {
            match self {
                Self::Io(error) => error,
                Self::Failure(failure) => failure.into_io(),
                error => $crate::Failure::wrap(error).into_io(),
            }
        }
    };
}

// Lets `?` turn the errors of this crate's checks into a crate error, which
// keeps each as its source.
#[macro_export]
macro_rules! failure_conversions {
    ($error:ty) => {
        impl ::core::convert::From<$crate::range::OutOfRange> for $error {
            fn from(error: $crate::range::OutOfRange) -> Self {
                Self::Failure($crate::Failure::wrap(error))
            }
        }

        impl ::core::convert::From<$crate::UnknownName> for $error {
            fn from(error: $crate::UnknownName) -> Self {
                Self::Failure($crate::Failure::wrap(error))
            }
        }

        impl ::core::convert::From<$crate::thread::Panicked> for $error {
            fn from(error: $crate::thread::Panicked) -> Self {
                Self::Failure($crate::Failure::wrap(error))
            }
        }
    };
}

// Lets `?` turn a system call's errno into a crate error with an
// `Io(io::Error)` variant.
#[macro_export]
macro_rules! errno_conversion {
    ($error:ty) => {
        impl ::core::convert::From<$crate::rustix::io::Errno> for $error {
            fn from(error: $crate::rustix::io::Errno) -> Self {
                Self::Io(::std::io::Error::from(error))
            }
        }
    };
}

// Lets `?` wrap the errors of other crates in the variants named for them. An
// I/O error inside one becomes the crate's own `Io`, since a transparent
// variant would hide it from `find` and `category_of`.
#[macro_export]
macro_rules! wrapped_errors {
    ($error:ty { $($variant:ident($wrapped:ident)),+ $(,)? }) => {$(
        impl ::core::convert::From<$wrapped::Error> for $error {
            fn from(error: $wrapped::Error) -> Self {
                match error {
                    $wrapped::Error::Io(error) => Self::Io(error),
                    error => Self::$variant(error),
                }
            }
        }
    )+};
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ErrorReport, range, testing::Result};

    #[derive(Debug, thiserror::Error)]
    enum Error {
        #[error(transparent)]
        Failure(Failure),

        #[error(transparent)]
        Io(#[from] io::Error),

        #[error("parse")]
        Parse,
    }

    #[expect(
        dead_code,
        reason = "the tests call a few of the generated constructors"
    )]
    impl Error {
        crate::failure_constructors!(pub(crate));

        fn category(&self) -> Category {
            match self {
                Self::Failure(failure) => failure.category(),
                Self::Io(error) => io_category(error),
                Self::Parse => Category::InvalidInput,
            }
        }
    }

    impl Categorized for Error {
        fn category(&self) -> Category {
            Self::category(self)
        }
    }

    crate::failure_conversions!(Error);

    #[test]
    fn test_the_chain_walk_finds_a_failure_inside_io_errors() {
        let failure = Failure::new(Category::Conflict, "taken").into_io();
        let outer = io::Error::other(failure);
        assert_eq!(category_of(&outer), Some(Category::Conflict));
        assert_eq!(
            io_category(&io::Error::from(io::ErrorKind::NotFound)),
            Category::NotFound
        );
    }

    #[test]
    fn test_with_source_keeps_the_category_of_a_typed_variant() {
        let error = Error::Parse.with_source(io::Error::other("leaf"));
        assert_eq!(error.category(), Category::InvalidInput);
        assert_eq!(error.report().to_string(), "parse: leaf");
        assert!(Error::not_found("gone").is_not_found());
        assert!(Error::busy("later").is_busy());
    }

    #[test]
    fn test_an_error_keeps_its_category_and_its_io_error_through_io() {
        assert_eq!(io_category(&Error::Parse.into_io()), Category::InvalidInput);
        assert_eq!(io_category(&Error::busy("later").into_io()), Category::Busy);
        let reset = Error::from(io::Error::from(io::ErrorKind::ConnectionReset));
        assert_eq!(reset.into_io().kind(), io::ErrorKind::ConnectionReset);
    }

    #[test]
    fn test_a_failed_check_stays_the_source_of_its_error() -> Result {
        let error = range::check("count", 9, 1..=3)
            .map_err(Error::from)
            .err()
            .ok_or("the check passed")?;
        assert_eq!(error.category(), Category::InvalidInput);
        assert_eq!(error.report().to_string(), "count must be between 1 and 3");
        let Error::Failure(failure) = &error else {
            return Err("not a failure".into());
        };
        assert!(find::<range::OutOfRange>(failure).is_some());
        Ok(())
    }

    #[test]
    fn test_a_busy_target_or_a_full_quota_is_a_temporary_refusal() {
        assert!(Error::busy("later").is_temporary_refusal());
        assert!(Error::quota_exceeded("full").is_temporary_refusal());
        assert!(!Error::conflict("taken").is_temporary_refusal());
    }
}
