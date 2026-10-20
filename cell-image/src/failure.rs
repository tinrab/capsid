//! Stable image-operation failure categories, independent of human diagnostics.

use std::{fmt, io};

use serde::{Deserialize, Serialize};

/// A failure's origin, without inferring categories from message text.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureCategory {
    /// Older persisted records or guests supplied only a human diagnostic.
    #[default]
    Unclassified,
    /// The supplied image or required content is malformed or fails integrity checks.
    InvalidInput,
    /// Required source or cached content could not be acquired.
    ContentUnavailable,
    /// Materialization, builder execution, or publication failed.
    ConversionFailed,
    /// The image or selected guest bundle requires an unsupported platform or protocol.
    GuestIncompatible,
    /// A configured storage or memory resource limit prevented completion.
    ResourceLimit,
    /// A bounded operation did not finish before its deadline.
    DeadlineExceeded,
    /// Host or supervisor loss interrupted the operation.
    Interrupted,
    /// Execution cannot be established safely; this does not authorize replay.
    UnknownOutcome,
}

impl FailureCategory {
    /// Stable identifier used in JSON and CLI diagnostics.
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

    /// Present an operation failure while keeping ordinary application exits separate.
    pub fn diagnostic(self, stage: &str, reason: &str) -> String {
        format!("{stage} [{}]: {reason}", self.as_str())
    }
}

/// A bounded diagnostic that can survive an I/O adapter or builder serial report.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImageFailure {
    /// Machine-readable origin.
    pub category: FailureCategory,
    /// Terminal-safe human diagnostic, at most 4 KiB.
    pub reason: String,
}

impl ImageFailure {
    /// Bound and escape external diagnostics while preserving their category.
    pub fn new(category: FailureCategory, reason: impl fmt::Display) -> Self {
        let mut bounded = String::new();
        for character in reason.to_string().chars().flat_map(char::escape_debug) {
            if bounded.len() + character.len_utf8() > 4093 {
                bounded.push_str("...");
                break;
            }
            bounded.push(character);
        }
        Self {
            category,
            reason: bounded,
        }
    }

    /// Preserve typed image failures and classify only authoritative I/O kinds.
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
        Self::new(category, error)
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
    fn diagnostics_cannot_emit_terminal_controls_or_exceed_the_bound() {
        let failure = ImageFailure::new(FailureCategory::InvalidInput, "\u{1b}[31m\n".repeat(1000));
        assert!(failure.reason.len() <= 4096);
        assert!(!failure.reason.chars().any(char::is_control));
        assert!(failure.reason.ends_with("..."));
    }

    #[test]
    fn io_adapters_preserve_the_original_category_and_message() {
        let failure = ImageFailure::new(FailureCategory::GuestIncompatible, "unsupported runtime");
        let error = io::Error::other(io::Error::other(failure));
        let recovered = ImageFailure::from_io(&error, FailureCategory::ConversionFailed);
        assert_eq!(recovered.category, FailureCategory::GuestIncompatible);
        assert_eq!(recovered.reason, "unsupported runtime");
    }
}
