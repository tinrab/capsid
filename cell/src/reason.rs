use std::fmt::Display;

pub const MAX_CHARS: usize = 1024;

pub const MAX_LOG_CHARS: usize = 512;

pub fn of(error: &(impl Display + ?Sized)) -> String {
    truncate(&error.to_string())
}

pub fn truncate(text: &str) -> String {
    text.chars().take(MAX_CHARS).collect()
}

pub fn for_log(error: &(impl Display + ?Sized)) -> String {
    error.to_string().chars().take(MAX_LOG_CHARS).collect()
}
