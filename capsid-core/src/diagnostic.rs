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

pub use crate::{
    diagnostic_error as error, diagnostic_info as info, diagnostic_warning as warning,
};
