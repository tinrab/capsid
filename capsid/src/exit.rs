use std::{
    os::unix::process::ExitStatusExt,
    process::{ExitCode, ExitStatus},
};

use capsid_protocol::ExitOutcome;

// The shell conventions that timeout(1) and container runtimes use.
pub(crate) const TIMED_OUT: u8 = 124;

pub(crate) const NO_OUTCOME: u8 = 125;

pub(crate) const INTERRUPTED: u8 = 130;

const SIGNAL_BASE: i32 = 128;

const SIGTERM: i32 = 15;

pub(crate) fn outcome(outcome: ExitOutcome) -> ExitCode {
    let code = match outcome {
        ExitOutcome::Code(code) => code,
        ExitOutcome::Signal(signal) => SIGNAL_BASE + signal,
        ExitOutcome::Unhealthy => SIGNAL_BASE + SIGTERM,
    };
    ExitCode::from(u8::try_from(code.clamp(0, 255)).unwrap_or(u8::MAX))
}

pub(crate) fn status(status: ExitStatus) -> ExitCode {
    outcome(match status.code() {
        Some(code) => ExitOutcome::Code(code),
        None => ExitOutcome::Signal(status.signal().unwrap_or(1)),
    })
}
