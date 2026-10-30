//! Bounded application readiness policy and observations, separate from process exit.

use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter, Result};

/// Capability for monitored HTTP readiness and publication gating.
pub const VERSION: u32 = crate::VERSION;

/// Result of one check. Response bodies and headers are never retained.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CheckResult {
    /// A successful file or HTTP check.
    Success,
    /// The configured file is absent or not a regular file.
    FileMissing,
    /// The guest loopback connection failed.
    ConnectionFailed,
    /// The complete check exceeded its deadline.
    Timeout,
    /// HTTP framing was invalid or exceeded the header limit.
    InvalidResponse,
    /// The endpoint returned a status outside 200..299.
    HttpStatus {
        /// HTTP status code.
        code: u16,
    },
    /// No recent check result is available.
    Stale,
    /// The check worker stopped unexpectedly.
    WorkerStopped,
}

impl Display for CheckResult {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        match self {
            Self::Success => f.write_str("readiness check succeeded"),
            Self::FileMissing => f.write_str("readiness file is missing or is not a regular file"),
            Self::ConnectionFailed => f.write_str("readiness endpoint could not be reached"),
            Self::Timeout => f.write_str("readiness check timed out"),
            Self::InvalidResponse => {
                f.write_str("readiness endpoint returned an invalid HTTP response")
            }
            Self::HttpStatus { code } => write!(f, "readiness check returned HTTP {code}"),
            Self::Stale => f.write_str("no recent readiness observation is available"),
            Self::WorkerStopped => f.write_str("readiness monitor stopped"),
        }
    }
}

/// Current readiness and bounded consecutive check counters.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Status {
    /// Whether new published connections may reach this application.
    pub ready: bool,
    /// Consecutive successes, capped at the configured success threshold.
    pub successes: u16,
    /// Consecutive failures, capped at the configured failure threshold.
    pub failures: u16,
    /// Last check result or monitor availability diagnostic; initially absent.
    pub last_result: Option<CheckResult>,
}

impl Status {
    /// Apply one result without turning readiness failure into application exit.
    pub fn observe(&mut self, result: CheckResult, success_threshold: u16, failure_threshold: u16) {
        if result == CheckResult::Success {
            self.failures = 0;
            self.successes = self.successes.saturating_add(1).min(success_threshold);
            if self.successes >= success_threshold {
                self.ready = true;
            }
        } else {
            self.successes = 0;
            self.failures = self.failures.saturating_add(1).min(failure_threshold);
            if self.failures >= failure_threshold {
                self.ready = false;
            }
        }
        self.last_result = Some(result);
    }

    /// A synchronous file observation with no hysteresis.
    pub fn file(present: bool) -> Self {
        let mut status = Self::default();
        status.observe(
            if present {
                CheckResult::Success
            } else {
                CheckResult::FileMissing
            },
            1,
            1,
        );
        status
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn readiness_requires_success_and_withdraws_only_at_the_failure_threshold() {
        let mut status = Status::default();
        status.observe(CheckResult::Success, 2, 3);
        assert!(!status.ready);
        status.observe(CheckResult::Success, 2, 3);
        assert!(status.ready);
        for _ in 0..2 {
            status.observe(CheckResult::Timeout, 2, 3);
            assert!(status.ready);
        }
        status.observe(CheckResult::Timeout, 2, 3);
        assert!(!status.ready);
        for _ in 0..100 {
            status.observe(CheckResult::Timeout, 2, 3);
        }
        assert_eq!(status.failures, 3);
        status.observe(CheckResult::Success, 2, 3);
        assert!(!status.ready);
        status.observe(CheckResult::Success, 2, 3);
        assert!(status.ready);
    }
}
