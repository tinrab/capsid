use std::{
    os::unix::process::ExitStatusExt,
    process::{ExitCode, ExitStatus},
};

use capsid_protocol::ExitOutcome;

// `EX_TEMPFAIL` of sysexits.h: the daemon stopped for a reason that a restart
// clears.
pub(crate) const TEMPORARY_FAILURE: u8 = 75;

pub(crate) const NO_OUTCOME: u8 = 125;

pub(crate) const INTERRUPTED: u8 = 130;

const SIGNAL_BASE: i32 = 128;

pub(crate) const SIGTERM: i32 = 15;

pub(crate) fn outcome(outcome: ExitOutcome) -> ExitCode {
    ExitCode::from(status_code(outcome))
}

// The guest picks these numbers. One that is no exit status is 255, so that
// it never reads as success or as another signal.
fn status_code(outcome: ExitOutcome) -> u8 {
    let code = match outcome {
        ExitOutcome::Code(code) => Some(code),
        ExitOutcome::Signal(signal) => SIGNAL_BASE.checked_add(signal),
        ExitOutcome::Unhealthy => Some(SIGNAL_BASE + SIGTERM),
    };
    match code.map(u8::try_from) {
        Some(Ok(code)) => code,
        Some(Err(_)) | None => u8::MAX,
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
    use super::*;

    #[test]
    fn test_a_status_out_of_range_is_never_success() {
        assert_eq!(status_code(ExitOutcome::Code(7)), 7);
        assert_eq!(status_code(ExitOutcome::Signal(9)), 137);
        assert_eq!(status_code(ExitOutcome::Unhealthy), 143);
        for outcome in [
            ExitOutcome::Code(-1),
            ExitOutcome::Code(256),
            ExitOutcome::Signal(i32::MAX),
        ] {
            assert_eq!(status_code(outcome), u8::MAX, "{outcome:?}");
        }
    }
}
