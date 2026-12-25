use capsid_protocol::lifecycle::Command;

use super::*;

fn step(name: &str, timeout_ms: Option<u64>) -> InitStep {
    InitStep {
        name: name.to_owned(),
        command: Command::new(vec!["/bin/true".to_owned()]),
        timeout_ms,
    }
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
