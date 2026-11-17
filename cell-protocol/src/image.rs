use std::{collections::BTreeMap, fmt, io};

use serde::{Deserialize, Serialize};

use crate::ErrorReport;

const MAX_FAILURE_REASON_BYTES: usize = 4096;

const TRUNCATION: &str = "...";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImageDefaults {
    pub entrypoint: Vec<String>,

    pub command: Vec<String>,

    pub environment: BTreeMap<String, String>,

    pub working_directory: String,

    pub user: String,

    pub stop_signal: String,
}

impl ImageDefaults {
    pub fn resolve_argv(&self, command: &[String], entrypoint: Option<&str>) -> Vec<String> {
        match entrypoint {
            Some(value) => {
                let mut result = if value.is_empty() {
                    Vec::new()
                } else {
                    vec![value.to_owned()]
                };
                result.extend_from_slice(command);
                result
            }
            None => self
                .entrypoint
                .iter()
                .chain(if command.is_empty() {
                    self.command.as_slice()
                } else {
                    command
                })
                .cloned()
                .collect(),
        }
    }

    pub fn argv(&self) -> Vec<String> {
        self.entrypoint
            .iter()
            .chain(&self.command)
            .cloned()
            .collect()
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureCategory {
    #[default]
    Unclassified,

    InvalidInput,

    ContentUnavailable,

    ConversionFailed,

    GuestIncompatible,

    ResourceLimit,

    DeadlineExceeded,

    Interrupted,

    UnknownOutcome,
}

impl FailureCategory {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unclassified => "unclassified",
            Self::InvalidInput => "invalid_input",
            Self::ContentUnavailable => "content_unavailable",
            Self::ConversionFailed => "conversion_failed",
            Self::GuestIncompatible => "guest_incompatible",
            Self::ResourceLimit => "resource_limit",
            Self::DeadlineExceeded => "deadline_exceeded",
            Self::Interrupted => "interrupted",
            Self::UnknownOutcome => "unknown_outcome",
        }
    }

    pub fn diagnostic(self, stage: &str, reason: &str) -> String {
        format!("{stage} [{}]: {reason}", self.as_str())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImageFailure {
    pub category: FailureCategory,

    pub reason: String,
}

impl ImageFailure {
    pub fn new(category: FailureCategory, reason: impl fmt::Display) -> Self {
        let mut bounded = String::new();
        for character in reason.to_string().chars().flat_map(char::escape_debug) {
            if bounded.len() + character.len_utf8() > MAX_FAILURE_REASON_BYTES - TRUNCATION.len() {
                bounded.push_str(TRUNCATION);
                break;
            }

            bounded.push(character);
        }
        Self {
            category,
            reason: bounded,
        }
    }

    pub fn from_io(error: &io::Error, fallback: FailureCategory) -> Self {
        if let Some(failure) = error
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<Self>())
        {
            return failure.clone();
        }

        if let Some(inner) = error
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<io::Error>())
        {
            return Self::from_io(inner, fallback);
        }

        let category = match error.kind() {
            io::ErrorKind::StorageFull | io::ErrorKind::OutOfMemory => {
                FailureCategory::ResourceLimit
            }
            io::ErrorKind::TimedOut => FailureCategory::DeadlineExceeded,
            _ => fallback,
        };
        Self::new(category, error.report())
    }

    pub fn is_bounded(&self) -> bool {
        self.reason.len() <= MAX_FAILURE_REASON_BYTES && !self.reason.chars().any(char::is_control)
    }
}

impl fmt::Display for ImageFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "[{}] {}", self.category.as_str(), self.reason)
    }
}

impl std::error::Error for ImageFailure {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_diagnostics_cannot_emit_terminal_controls_or_exceed_the_bound() {
        let failure = ImageFailure::new(FailureCategory::InvalidInput, "\u{1b}[31m\n".repeat(1000));
        assert!(failure.reason.len() <= MAX_FAILURE_REASON_BYTES);
        assert!(failure.is_bounded());
        assert!(failure.reason.ends_with(TRUNCATION));
    }

    #[test]
    fn test_io_adapters_preserve_the_original_category_and_message() {
        let failure = ImageFailure::new(FailureCategory::GuestIncompatible, "unsupported runtime");
        let error = io::Error::other(io::Error::other(failure));
        let recovered = ImageFailure::from_io(&error, FailureCategory::ConversionFailed);
        assert_eq!(recovered.category, FailureCategory::GuestIncompatible);
        assert_eq!(recovered.reason, "unsupported runtime");
    }
}
