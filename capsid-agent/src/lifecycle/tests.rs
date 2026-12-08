use std::collections::BTreeMap;

use capsid_guest::Error;
use nix::unistd::{Gid, Uid};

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
    fn spawn(&mut self, name: &str) -> Result<Process> {
        self.next += 1;
        let pid = Pid::from_raw(PID_MAX + self.next);
        self.started.push((name.to_owned(), pid));
        Ok(Process::tracked(pid))
    }

    fn pid(&self, name: &str) -> Pid {
        self.started
            .iter()
            .rev()
            .find(|(started, _)| started == name)
            .map(|(_, pid)| *pid)
            .unwrap_or(Pid::from_raw(0))
    }
}

#[test]
fn test_init_steps_run_one_at_a_time_and_stop_at_the_first_failure() {
    let now = Instant::now();
    let mut spawner = Spawner::default();
    let mut init = Init::new(vec![step("first", None), step("second", None)]);
    let advance = |init: &mut Init, spawner: &mut Spawner| {
        init.advance(now, |step| spawner.spawn(&step.name))
    };
    assert_eq!(
        advance(&mut init, &mut spawner),
        Progress::Running("init step first is running".to_owned())
    );
    assert_eq!(spawner.started.len(), 1);
    assert!(init.exited(spawner.pid("first"), ExitOutcome::Code(0)));
    assert_eq!(
        advance(&mut init, &mut spawner),
        Progress::Running("init step second is running".to_owned())
    );
    assert!(init.exited(spawner.pid("second"), ExitOutcome::Code(3)));
    assert_eq!(
        advance(&mut init, &mut spawner),
        Progress::Failed("init step second ended with exit status 3".to_owned())
    );

    let mut empty = Init::new(Vec::new());
    assert_eq!(advance(&mut empty, &mut spawner), Progress::Done);
}

#[test]
fn test_an_init_step_fails_when_it_outlives_its_timeout_or_cannot_start() {
    let start = Instant::now();
    let mut spawner = Spawner::default();
    let mut init = Init::new(vec![step("slow", Some(1_000))]);
    assert!(matches!(
        init.advance(start, |step| spawner.spawn(&step.name)),
        Progress::Running(_)
    ));
    assert_eq!(
        init.advance(start + Duration::from_secs(2), |_| unreachable!()),
        Progress::Failed("init step slow timed out".to_owned())
    );

    let mut init = Init::new(vec![step("missing", None)]);
    let progress = init.advance(start, |_| Err(Error::Invalid("no such file")));
    assert!(
        matches!(&progress, Progress::Failed(message) if message.starts_with("init step missing could not start")),
        "{progress:?}"
    );
}

#[test]
fn test_sidecars_start_again_with_a_growing_backoff_until_the_attempt_stops() -> Result<()> {
    let start = Instant::now();
    let mut spawner = Spawner::default();
    let mut sidecars = Sidecars::start(vec![sidecar("proxy")], start, |spec, _| {
        spawner.spawn(&spec.name)
    })?;
    assert_eq!(sidecars.waiting(), None);
    assert!(sidecars.running());

    let mut at = start;
    for (failure, delay) in [1, 2, 4].into_iter().enumerate() {
        assert!(sidecars.exited(spawner.pid("proxy"), ExitOutcome::Code(1)));
        let events = sidecars.tick(at, |_, _| true, |_, _| unreachable!());
        assert!(
            matches!(&events[..], [(name, Exit::Restart(_, backoff))] if name == "proxy" && *backoff == Duration::from_secs(delay)),
            "failure {failure}"
        );
        assert!(!sidecars.running());
        at += Duration::from_secs(delay);
        sidecars.tick(at, |_, _| true, |spec, _| spawner.spawn(&spec.name));
        assert!(sidecars.running());
    }
    assert_eq!(sidecars.statuses(|_| true)[0].restarts, 3);

    // A sidecar that ran for a while starts again after the first backoff.
    at += STABLE_RUN;
    assert!(sidecars.exited(spawner.pid("proxy"), ExitOutcome::Code(1)));
    let events = sidecars.tick(at, |_, _| true, |_, _| unreachable!());
    assert!(matches!(&events[..], [(_, Exit::Restart(_, backoff))] if *backoff == FIRST_BACKOFF));

    // Once the attempt stops, an exit is final.
    at += FIRST_BACKOFF;
    sidecars.tick(at, |_, _| true, |spec, _| spawner.spawn(&spec.name));
    sidecars.stop(Signal::SIGTERM);
    assert!(sidecars.exited(spawner.pid("proxy"), ExitOutcome::Signal(15)));
    let events = sidecars.tick(at + MAX_BACKOFF, |_, _| true, |_, _| unreachable!());
    assert!(matches!(&events[..], [(_, Exit::Stopped)]));
    assert!(!sidecars.running());
    Ok(())
}

#[test]
fn test_backoff_doubles_from_one_second_to_thirty() {
    let delays: Vec<_> = (0..8).map(|failures| backoff(failures).as_secs()).collect();
    assert_eq!(delays, [1, 2, 4, 8, 16, 30, 30, 30]);
}
