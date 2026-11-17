use std::error::Error as StdError;

use cell_protocol::ErrorReport;

pub const MAX_CHARS: usize = 1024;

pub const MAX_LOG_CHARS: usize = 512;

pub fn of(error: &(impl StdError + ?Sized)) -> String {
    truncate(&error.report().to_string())
}

pub fn truncate(text: &str) -> String {
    text.chars().take(MAX_CHARS).collect()
}

pub fn for_log(error: &(impl StdError + ?Sized)) -> String {
    error
        .report()
        .to_string()
        .chars()
        .take(MAX_LOG_CHARS)
        .collect()
}
