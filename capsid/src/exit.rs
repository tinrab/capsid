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
