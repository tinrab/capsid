use std::{
    os::unix::process::ExitStatusExt,
    process::{self, ExitCode, ExitStatus},
};

use capsid_protocol::ExitOutcome;
use tokio::{signal::unix::Signal, task};

// `EX_TEMPFAIL` of sysexits.h: the daemon stopped for a reason that a restart
// clears.
pub(crate) const TEMPORARY_FAILURE: u8 = 75;

// What `capsid check` found, beside the codes of the command's own failures.
pub(crate) const VIOLATION: u8 = 20;

pub(crate) const STUCK: u8 = 21;

pub(crate) const INCONCLUSIVE: u8 = 22;

pub(crate) const NO_OUTCOME: u8 = 125;

pub(crate) const INTERRUPTED: u8 = 130;

const SIGNAL_BASE: i32 = 128;

const SIGTERM: i32 = 15;

pub(crate) fn interrupted() -> ! {
    process::exit(INTERRUPTED.into())
}

// For a command that has nothing to undo any more. A process that listened for
// interrupts once has to end itself: the default action doesn't come back.
pub(crate) fn on_interrupt(mut interrupts: Signal) {
    task::spawn(async move {
        interrupts.recv().await;
        interrupted();
    });
}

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
