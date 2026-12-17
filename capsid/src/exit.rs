use std::{
    os::unix::process::ExitStatusExt,
    process::{ExitCode, ExitStatus},
};

use capsid_core::Category;
use capsid_protocol::ExitOutcome;

// The shell conventions that timeout(1) and container runtimes use.
pub(crate) const TIMED_OUT: u8 = 124;

pub(crate) const NO_OUTCOME: u8 = 125;

pub(crate) const INTERRUPTED: u8 = 130;

// Each category a failure of Capsid itself exits with, so a program can tell
// them apart without reading the reason. A bad command line is invalid input,
// which is clap's own 2.
pub(crate) fn failure(category: Category) -> u8 {
    match category {
        Category::Internal => 1,
        Category::InvalidInput => 2,
        Category::NotFound => 3,
        Category::Conflict => 4,
        Category::PreconditionFailed => 5,
        Category::Busy => 6,
        Category::QuotaExceeded => 7,
        Category::StorageFull => 8,
        Category::PermissionDenied => 9,
        Category::Unauthenticated => 10,
        Category::Unsupported => 11,
        Category::TimedOut => TIMED_OUT,
    }
}

const SIGNAL_BASE: i32 = 128;

pub(crate) const SIGTERM: i32 = 15;

pub(crate) fn outcome(outcome: ExitOutcome) -> ExitCode {
    let code = match outcome {
        ExitOutcome::Code(code) => code,
        ExitOutcome::Signal(signal) => SIGNAL_BASE + signal,
        ExitOutcome::Unhealthy => SIGNAL_BASE + SIGTERM,
    };
    // A status outside 0..=255 clamps to the nearest one, rather than wrapping
    // to a code that would read as success or as another signal.
    match u8::try_from(code) {
        Ok(code) => ExitCode::from(code),
        Err(_) if code < 0 => ExitCode::from(0),
        Err(_) => ExitCode::from(u8::MAX),
    }
}

pub(crate) fn status(status: ExitStatus) -> ExitCode {
    outcome(match status.code() {
        Some(code) => ExitOutcome::Code(code),
        None => ExitOutcome::Signal(status.signal().unwrap_or(1)),
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn test_each_category_exits_with_its_own_code() {
        let codes: BTreeSet<u8> = Category::ALL
            .iter()
            .map(|category| failure(*category))
            .collect();
        assert_eq!(codes.len(), Category::ALL.len());
        assert!(!codes.contains(&0));
        assert_eq!(failure(Category::TimedOut), TIMED_OUT);
        assert_eq!(failure(Category::InvalidInput), 2);
    }
}
