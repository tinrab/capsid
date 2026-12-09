use std::fmt;

// Every background failure goes through here, in host and guest programs
// alike, so a switch to a structured logger changes one place.
pub fn emit(level: &str, message: fmt::Arguments<'_>) {
    // no-slop-allow: no-library-printing -- the one place library diagnostics reach stderr
    eprintln!("{level}: {message}");
}

#[macro_export]
macro_rules! diagnostic_info {
    ($($argument:tt)*) => {
        $crate::diagnostic::emit("info", format_args!($($argument)*))
    };
}

#[macro_export]
macro_rules! diagnostic_warning {
    ($($argument:tt)*) => {
        $crate::diagnostic::emit("warning", format_args!($($argument)*))
    };
}

#[macro_export]
macro_rules! diagnostic_error {
    ($($argument:tt)*) => {
        $crate::diagnostic::emit("error", format_args!($($argument)*))
    };
}

// The last failure of repeated work, reported once each time it changes so
// that a loop which keeps failing the same way does not flood the log.
#[derive(Debug, Default)]
pub struct Repeated(Option<String>);

impl Repeated {
    pub fn update(&mut self, what: &str, failure: Option<String>) {
        if let Some(failure) = &failure
            && self.0.as_ref() != Some(failure)
        {
            emit("error", format_args!("{what}: {failure}"));
        }

        self.0 = failure;
    }

    pub fn last(&self) -> Option<&str> {
        self.0.as_deref()
    }
}

pub use crate::{
    diagnostic_error as error, diagnostic_info as info, diagnostic_warning as warning,
};
