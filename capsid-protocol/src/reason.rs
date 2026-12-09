use std::error::Error as StdError;

use capsid_core::ErrorReport;

pub const MAX_CHARS: usize = 1024;

pub const MAX_LOG_CHARS: usize = 512;

pub fn of(error: &(impl StdError + ?Sized)) -> String {
    error.report().truncated(MAX_CHARS)
}

pub fn truncate(text: &str) -> String {
    capsid_core::truncate(text, MAX_CHARS)
}

pub fn for_log(error: &(impl StdError + ?Sized)) -> String {
    error.report().truncated(MAX_LOG_CHARS)
}
