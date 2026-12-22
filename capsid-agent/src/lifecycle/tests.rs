use std::collections::BTreeMap;

use capsid_guest::Error;
use rustix::process::{Gid, Uid};

use super::*;
use crate::identity::Identity;

fn step(name: &str, timeout_ms: Option<u64>) -> InitStep {
    InitStep {
        name: name.to_owned(),
        argv: vec!["/bin/true".to_owned()],
        environment: BTreeMap::new(),
        user: None,
        working_directory: None,
        timeout_ms,
    }
}

fn sidecar(name: &str) -> (Sidecar, LaunchContext) {
    let spec = Sidecar {
        name: name.to_owned(),
        argv: vec!["/bin/sleep".to_owned(), "60".to_owned()],
        environment: BTreeMap::new(),
        user: None,
        working_directory: None,
        readiness: None,
    };
    let context = LaunchContext {
        identity: Identity {
            uid: Uid::from_raw(0),
            gid: Gid::from_raw(0),
            groups: Vec::new(),
        },
        settings: Default::default(),
        env: BTreeMap::new(),
    };
    (spec, context)
}

// Above the largest PID Linux allows, so signals to these reach no process.
const PID_MAX: i32 = 1 << 22;

// Hands out fake processes with increasing PIDs, and records which command
// each one stands for.
#[derive(Default)]
struct Spawner {
    next: i32,

    started: Vec<(String, Pid)>,
}

impl Spawner {
    fn spawn(&mut self, name: &str) -> Process {
        self.next += 1;
        let pid = Pid::from_raw(PID_MAX + self.next).unwrap_or(Pid::INIT);
        self.started.push((name.to_owned(), pid));
        Process::tracked(pid)
    }

    fn pid(&self, name: &str) -> Pid {
        self.started
            .iter()
            .rev()
            .find(|(started, _)| started == name)
            .map_or(Pid::INIT, |(_, pid)| *pid)
    }
}

#[test]
fn test_init_steps_run_one_at_a_time_and_stop_at_the_first_failure() {
    let now = Instant::now();
    let mut spawner = Spawner::default();
    let mut init = Init::new(vec![step("first", None), step("second", None)]);
    let advance = |init: &mut Init, spawner: &mut Spawner| {
        init.advance(now, |step| Ok(spawner.spawn(&step.name)))
    };
    assert_eq!(advance(&mut init, &mut spawner), Progress::Running);
    assert_eq!(spawner.started.len(), 1);
    assert!(init.exited(spawner.pid("first"), ExitOutcome::Code(0)));
    assert_eq!(advance(&mut init, &mut spawner), Progress::Running);
    assert_eq!(spawner.started.len(), 2);
    assert!(init.exited(spawner.pid("second"), ExitOutcome::Code(3)));
    assert_eq!(
        advance(&mut init, &mut spawner),
        Progress::Failed {
            step: "second".to_owned(),
            reason: "ended with exit status 3".to_owned(),
        }
    );

    let mut empty = Init::new(Vec::new());
    assert_eq!(advance(&mut empty, &mut spawner), Progress::Done);
}

#[test]
fn test_an_init_step_fails_when_it_outlives_its_timeout_or_cannot_start() {
    let start = Instant::now();
    let mut spawner = Spawner::default();
    let mut init = Init::new(vec![step("slow", Some(1_000))]);
    assert_eq!(
        init.advance(start, |step| Ok(spawner.spawn(&step.name))),
        Progress::Running
    );
    assert_eq!(
        init.advance(start + Duration::from_secs(2), |_| unreachable!()),
        Progress::Failed {
            step: "slow".to_owned(),
            reason: "timed out".to_owned(),
        }
    );

    let mut init = Init::new(vec![step("missing", None)]);
    let progress = init.advance(start, |_| Err(Error::invalid("no such file")));
    assert!(
        matches!(&progress, Progress::Failed { step, reason } if step == "missing" && reason.starts_with("could not start")),
        "{progress:?}"
    );
}

#[test]
fn test_sidecars_start_again_with_a_growing_backoff_until_the_attempt_stops() -> Result<()> {
    let start = Instant::now();
    let mut spawner = Spawner::default();
    let mut sidecars = Sidecars::start(vec![sidecar("proxy")], start, |spec, _| {
        Ok(spawner.spawn(&spec.name))
    })?;
    assert!(sidecars.ready());
    assert!(sidecars.running());

    let mut at = start;
    for (failure, delay) in [1, 2, 4].into_iter().enumerate() {
        assert!(sidecars.exited(spawner.pid("proxy"), ExitOutcome::Code(1)));
        let restarts = sidecars.tick(at, |_, _| true, |_, _| unreachable!());
        assert!(
            matches!(&restarts[..], [restart] if restart.name == "proxy" && restart.delay == Duration::from_secs(delay)),
            "failure {failure}"
        );
        assert!(!sidecars.running());
        at += Duration::from_secs(delay);
        sidecars.tick(at, |_, _| true, |spec, _| Ok(spawner.spawn(&spec.name)));
        assert!(sidecars.running());
    }
    assert_eq!(sidecars.statuses(|_| true)[0].restarts, 3);

    // A sidecar that ran for a while starts again after the first backoff.
    at += STABLE_RUN;
    assert!(sidecars.exited(spawner.pid("proxy"), ExitOutcome::Code(1)));
    let restarts = sidecars.tick(at, |_, _| true, |_, _| unreachable!());
    assert!(matches!(&restarts[..], [restart] if restart.delay == FIRST_BACKOFF));

    // Once the attempt stops, an exit is final.
    at += FIRST_BACKOFF;
    sidecars.tick(at, |_, _| true, |spec, _| Ok(spawner.spawn(&spec.name)));
    sidecars.stop(Signal::TERM);
    assert!(sidecars.exited(spawner.pid("proxy"), ExitOutcome::Signal(15)));
    let restarts = sidecars.tick(at + MAX_BACKOFF, |_, _| true, |_, _| unreachable!());
    assert!(restarts.is_empty());
    assert!(!sidecars.running());
    Ok(())
}

#[test]
fn test_backoff_doubles_from_one_second_to_thirty() {
    let delays: Vec<_> = (0..8).map(|failures| backoff(failures).as_secs()).collect();
    assert_eq!(delays, [1, 2, 4, 8, 16, 30, 30, 30]);
}
