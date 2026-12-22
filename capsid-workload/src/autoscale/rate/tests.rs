use super::*;

const TICK_INTERVAL: Duration = Duration::from_secs(1);

fn policy(min_replicas: u16, max_replicas: u16) -> Policy {
    Policy {
        min_replicas,
        max_replicas,
        scale_up_window_ms: 0,
        scale_down_window_ms: 60_000,
        ..Policy::default()
    }
}

fn wants(target: u16) -> Demand {
    Demand {
        target,
        complete: true,
        waking: false,
    }
}

struct Service {
    history: History,

    policy: Policy,

    count: u16,

    now: Instant,
}

impl Service {
    fn new(policy: Policy, count: u16) -> Self {
        Self {
            history: History::default(),
            policy,
            count,
            now: Instant::now(),
        }
    }

    fn run(&mut self, seconds: u32, demand: Demand) -> Vec<u16> {
        let mut counts = vec![self.count];
        for _ in 0..seconds {
            if let Outcome::Set(count) =
                self.history
                    .decide(&self.policy, self.count, demand, self.now)
            {
                self.count = count;
                counts.push(count);
            }

            self.now += TICK_INTERVAL;
        }
        counts
    }
}

#[test]
fn test_sixteen_replicas_take_less_than_a_minute() {
    let mut service = Service::new(policy(1, 16), 1);
    assert_eq!(service.run(59, wants(16)), [1, 5, 10, 16]);
}

#[test]
fn test_scaling_down_waits_for_the_window_and_halves() {
    let mut service = Service::new(policy(1, 16), 16);
    assert_eq!(service.run(60, wants(1)), [16]);
    assert_eq!(service.run(61, wants(1)), [16, 8, 4, 2, 1]);
}

#[test]
fn test_one_busy_moment_in_the_window_keeps_the_count() {
    let mut service = Service::new(policy(1, 16), 8);
    service.run(50, wants(1));
    service.run(1, wants(8));
    assert_eq!(service.run(59, wants(1)), [8]);
}

#[test]
fn test_a_missing_reporter_allows_up_and_not_down() {
    let mut service = Service::new(policy(1, 16), 4);
    let partial = Demand {
        complete: false,
        ..wants(1)
    };
    assert_eq!(service.run(300, partial), [4]);
    let busy = Demand {
        complete: false,
        ..wants(6)
    };
    assert_eq!(service.run(1, busy), [4, 6]);
    // The window starts again once everyone reports.
    assert_eq!(service.run(60, wants(1)), [6]);
}

#[test]
fn test_waking_skips_the_window() {
    let mut service = Service::new(
        Policy {
            scale_up_window_ms: 30_000,
            ..policy(0, 4)
        },
        0,
    );
    let waking = Demand {
        waking: true,
        ..wants(1)
    };
    assert_eq!(service.run(1, waking), [0, 1]);
}

#[test]
fn test_the_limits_are_reported() {
    let mut service = Service::new(policy(2, 4), 4);
    let outcome = service
        .history
        .decide(&service.policy, 4, wants(9), service.now);
    assert_eq!(outcome, Outcome::AtLimit(Direction::Up));
    let outcome = service
        .history
        .decide(&service.policy, 2, wants(0), service.now);
    assert_eq!(outcome, Outcome::AtLimit(Direction::Down));
}
