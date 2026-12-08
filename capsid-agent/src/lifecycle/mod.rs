use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

use capsid_guest::Result;
use capsid_protocol::{
    ExitOutcome,
    lifecycle::{InitStep, Sidecar, SidecarStatus},
};
use nix::{
    sys::signal::{Signal, killpg},
    unistd::Pid,
};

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
    Running(String),

    Done,

    Failed(String),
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
                        return Progress::Failed(format!(
                            "init step {} ended with {outcome}",
                            step.name
                        ));
                    }
                    None if step.deadline.is_some_and(|deadline| now >= deadline) => {
                        let _ = killpg(step.process.pid, Signal::SIGKILL);
                        return Progress::Failed(format!("init step {} timed out", step.name));
                    }
                    None => return Progress::Running(format!("init step {} is running", step.name)),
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
                    return Progress::Failed(format!(
                        "init step {} could not start: {}",
                        next.name,
                        capsid_guest::diagnostic(&error)
                    ));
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
            let _ = killpg(step.process.pid, Signal::SIGKILL);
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

// What a sidecar's exit means for the agent.
pub(crate) enum Exit {
    Restart(String, Duration),

    Stopped,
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
            let readiness = spec.readiness.as_ref().map(Check::start).transpose()?;
            let process = spawn(&spec, &context)?;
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

    // Whether every sidecar has passed its readiness check once, or the name
    // of the first that has not.
    pub(crate) fn waiting(&self) -> Option<&str> {
        self.members
            .iter()
            .find(|member| !member.ready_once)
            .map(|member| member.spec.name.as_str())
    }

    // Runs the readiness checks, which `check` ticks and reads, and starts
    // sidecars whose backoff is over; a failed start counts as an exit.
    pub(crate) fn tick(
        &mut self,
        now: Instant,
        mut check: impl FnMut(&mut Check, &LaunchContext) -> bool,
        mut spawn: impl FnMut(&Sidecar, &LaunchContext) -> Result<Process>,
    ) -> Vec<(String, Exit)> {
        let mut events = Vec::new();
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
                    events.push((member.spec.name.clone(), Exit::Stopped));
                    continue;
                }

                if now.duration_since(member.started_at) >= STABLE_RUN {
                    member.failures = 0;
                }

                let delay = backoff(member.failures);
                member.failures = member.failures.saturating_add(1);
                member.restart_at = Some(now + delay);
                events.push((
                    member.spec.name.clone(),
                    Exit::Restart(format!("ended with {outcome}"), delay),
                ));
            }

            if !self.stopping
                && member.process.is_none()
                && member.restart_at.is_some_and(|at| now >= at)
            {
                member.restart_at = None;
                member.restarts = member.restarts.saturating_add(1);
                member.started_at = now;
                match spawn(&member.spec, &member.context) {
                    Ok(process) => {
                        member.process = Some(process);
                        if let Some(probe) = &member.spec.readiness {
                            member.readiness = Check::start(probe).ok();
                        }
                    }
                    Err(error) => {
                        let delay = backoff(member.failures);
                        member.failures = member.failures.saturating_add(1);
                        member.restart_at = Some(now + delay);
                        events.push((
                            member.spec.name.clone(),
                            Exit::Restart(
                                format!("could not start: {}", capsid_guest::diagnostic(&error)),
                                delay,
                            ),
                        ));
                    }
                }
            }
        }
        events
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
                let _ = killpg(process.pid, signal);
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

fn backoff(failures: u32) -> Duration {
    FIRST_BACKOFF
        .saturating_mul(1 << failures.min(5))
        .min(MAX_BACKOFF)
}

#[cfg(test)]
mod tests;
