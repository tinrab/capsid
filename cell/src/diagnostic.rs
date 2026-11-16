use std::fmt;

// Every background failure the library reports goes through here, so a switch to
// a structured logger changes one place.
pub(crate) fn emit(level: &str, message: fmt::Arguments<'_>) {
    eprintln!("{level}: {message}");
}

macro_rules! warning {
    ($($argument:tt)*) => {
        $crate::diagnostic::emit("warning", format_args!($($argument)*))
    };
}

macro_rules! error {
    ($($argument:tt)*) => {
        $crate::diagnostic::emit("error", format_args!($($argument)*))
    };
}

pub(crate) use error;
pub(crate) use warning;
