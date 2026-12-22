use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

use capsid_guest::Result;
use capsid_protocol::{
    ExitOutcome,
    lifecycle::{InitStep, Sidecar, SidecarStatus},
    reason,
};
use rustix::process::{Pid, Signal, kill_process_group};

use crate::{
    checks::Check,
    process::{LaunchContext, Process},
};

const FIRST_BACKOFF: Duration = Duration::from_secs(1);

const MAX_BACKOFF: Duration = Duration::from_secs(30);

// A sidecar that ran this long before it exited starts again without delay.
const STABLE_RUN: Duration = Duration::from_secs(60);

// Where the init steps are.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Progress {
    Running,

    Done,

    Failed { step: String, reason: String },
}

struct Step {
    name: String,
    process: Process,
    deadline: Option<Instant>,
}

// The init steps of one launch, run one at a time in order.
pub(crate) struct Init {
    waiting: VecDeque<InitStep>,
    current: Option<Step>,
}

impl Init {
    pub(crate) fn new(steps: Vec<InitStep>) -> Self {
        Self {
            waiting: steps.into(),
            current: None,
        }
    }

    // Starts the next step once the current one succeeds, and fails on the
    // first step that does not.
    pub(crate) fn advance(
        &mut self,
        now: Instant,
        mut spawn: impl FnMut(&InitStep) -> Result<Process>,
    ) -> Progress {
        loop {
            if let Some(step) = &self.current {
                match step.process.outcome {
                    Some(ExitOutcome::Code(0)) => self.current = None,
                    Some(outcome) => {
                        return Progress::Failed {
                            step: step.name.clone(),
                            reason: format!("ended with {outcome}"),
                        };
                    }
                    None if step.deadline.is_some_and(|deadline| now >= deadline) => {
                        let _ = kill_process_group(step.process.pid, Signal::KILL);
                        return Progress::Failed {
                            step: step.name.clone(),
                            reason: "timed out".to_owned(),
                        };
                    }
                    None => return Progress::Running,
                }
            }

            let Some(next) = self.waiting.pop_front() else {
                return Progress::Done;
            };
            match spawn(&next) {
                Ok(process) => {
                    self.current = Some(Step {
                        deadline: next
                            .timeout_ms
                            .map(|timeout| now + Duration::from_millis(timeout)),
                        name: next.name,
                        process,
                    });
                }
                Err(error) => {
                    return Progress::Failed {
                        step: next.name,
                        reason: format!("could not start: {}", reason::of(&error)),
                    };
                }
            }
        }
    }

    pub(crate) fn exited(&mut self, pid: Pid, outcome: ExitOutcome) -> bool {
        match &mut self.current {
            Some(step) if step.process.pid == pid && step.process.is_running() => {
                step.process.outcome = Some(outcome);
                true
            }
            _ => false,
        }
    }

    pub(crate) fn kill(&self) {
        if let Some(step) = &self.current
            && step.process.is_running()
        {
            let _ = kill_process_group(step.process.pid, Signal::KILL);
        }
    }
}

struct Member {
    spec: Sidecar,
    context: LaunchContext,
    process: Option<Process>,
    started_at: Instant,
    readiness: Option<Check>,
    // Passed its readiness check once, which is all the application waits for.
    ready_once: bool,
    restarts: u32,
    // Exits in a row that came soon after a start, which set the backoff.
    failures: u32,
    restart_at: Option<Instant>,
}

impl Member {
    // Schedules the next start after a backoff that grows with each exit in
    // a row.
    fn delay(&mut self, now: Instant, reason: String) -> Restart {
        let delay = backoff(self.failures);
        self.failures = self.failures.saturating_add(1);
        self.restart_at = Some(now + delay);
        Restart {
            name: self.spec.name.clone(),
            reason,
            delay,
        }
    }
}

// A sidecar that exited, or failed to start, and starts again after `delay`.
pub(crate) struct Restart {
    pub name: String,
    pub reason: String,
    pub delay: Duration,
}

// The sidecars of one attempt. They start again when they exit until the
// attempt stops.
#[derive(Default)]
pub(crate) struct Sidecars {
    members: Vec<Member>,
    stopping: bool,
}

impl Sidecars {
    pub(crate) fn start(
        sidecars: Vec<(Sidecar, LaunchContext)>,
        now: Instant,
        mut spawn: impl FnMut(&Sidecar, &LaunchContext) -> Result<Process>,
    ) -> Result<Self> {
        let mut members = Vec::with_capacity(sidecars.len());
        for (spec, context) in sidecars {
            let (process, readiness) = launch(&spec, &context, &mut spawn)?;
            members.push(Member {
                ready_once: readiness.is_none(),
                spec,
                context,
                process: Some(process),
                started_at: now,
                readiness,
                restarts: 0,
                failures: 0,
                restart_at: None,
            });
        }
        Ok(Self {
            members,
            stopping: false,
        })
    }

    // Whether every sidecar has passed its readiness check once.
    pub(crate) fn ready(&self) -> bool {
        self.members.iter().all(|member| member.ready_once)
    }

    // Runs the readiness checks, which `check` ticks and reads, and starts
    // sidecars whose backoff is over; a failed start counts as an exit.
    pub(crate) fn tick(
        &mut self,
        now: Instant,
        mut check: impl FnMut(&mut Check, &LaunchContext) -> bool,
        mut spawn: impl FnMut(&Sidecar, &LaunchContext) -> Result<Process>,
    ) -> Vec<Restart> {
        let mut restarts = Vec::new();
        for member in &mut self.members {
            if let Some(readiness) = &mut member.readiness
                && member.process.as_ref().is_some_and(Process::is_running)
            {
                member.ready_once |= check(readiness, &member.context);
            }

            if let Some(process) = &member.process
                && let Some(outcome) = process.outcome
            {
                member.process = None;
                if self.stopping {
                    continue;
                }

                if now.duration_since(member.started_at) >= STABLE_RUN {
                    member.failures = 0;
                }

                restarts.push(member.delay(now, format!("ended with {outcome}")));
            }

            if !self.stopping
                && member.process.is_none()
                && member.restart_at.is_some_and(|at| now >= at)
            {
                member.restart_at = None;
                member.restarts = member.restarts.saturating_add(1);
                member.started_at = now;
                match launch(&member.spec, &member.context, &mut spawn) {
                    Ok((process, readiness)) => {
                        member.process = Some(process);
                        member.readiness = readiness;
                    }
                    Err(error) => {
                        let reason = format!("could not start: {}", reason::of(&error));
                        restarts.push(member.delay(now, reason));
                    }
                }
            }
        }
        restarts
    }

    pub(crate) fn exited(&mut self, pid: Pid, outcome: ExitOutcome) -> bool {
        for member in &mut self.members {
            if let Some(process) = &mut member.process
                && process.pid == pid
                && process.is_running()
            {
                process.outcome = Some(outcome);
                return true;
            }

            if member
                .readiness
                .as_mut()
                .is_some_and(|check| check.exited(pid, outcome))
            {
                return true;
            }
        }
        false
    }

    // Sends every running sidecar `signal` and keeps them from starting
    // again.
    pub(crate) fn stop(&mut self, signal: Signal) {
        self.stopping = true;
        for member in &self.members {
            if let Some(process) = &member.process
                && process.is_running()
            {
                let _ = kill_process_group(process.pid, signal);
            }
        }
    }

    pub(crate) fn running(&self) -> bool {
        self.members
            .iter()
            .any(|member| member.process.as_ref().is_some_and(Process::is_running))
    }

    pub(crate) fn statuses(&self, ready: impl Fn(&Check) -> bool) -> Vec<SidecarStatus> {
        self.members
            .iter()
            .map(|member| SidecarStatus {
                name: member.spec.name.clone(),
                running: member.process.as_ref().is_some_and(Process::is_running),
                ready: member.readiness.as_ref().is_none_or(&ready),
                restarts: member.restarts,
            })
            .collect()
    }
}

// Starts a sidecar and its readiness check. The check goes first, since a
// process without one could never become ready.
fn launch(
    spec: &Sidecar,
    context: &LaunchContext,
    spawn: &mut impl FnMut(&Sidecar, &LaunchContext) -> Result<Process>,
) -> Result<(Process, Option<Check>)> {
    let readiness = spec.readiness.as_ref().map(Check::start).transpose()?;
    Ok((spawn(spec, context)?, readiness))
}

fn backoff(failures: u32) -> Duration {
    FIRST_BACKOFF
        .saturating_mul(1 << failures.min(5))
        .min(MAX_BACKOFF)
}

#[cfg(test)]
mod tests;
