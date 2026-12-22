use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

use capsid_model::autoscale::{Direction, Policy};

// How much the count may change, measured from where it was this long ago.
const RATE_INTERVAL: Duration = Duration::from_secs(15);

const MIN_RISE: u16 = 4;

// What the leader remembers of one service between rounds. It is not stored:
// a new leader starts over, and so waits a whole window before it scales down.
#[derive(Default)]
pub(crate) struct History {
    targets: VecDeque<(Instant, u16)>,

    counts: VecDeque<(Instant, u16)>,

    // Since when every expected reporter has reported without a gap.
    complete_since: Option<Instant>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Demand {
    // What the fresh reports ask for; a lower bound while some are missing.
    pub target: u16,

    pub complete: bool,

    // Requests wait and no replica could take them.
    pub waking: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    Keep,

    Set(u16),

    AtLimit(Direction),

    // The target differs, but has not for long enough.
    Window(Direction),

    // The count already changed as much as it may in this period.
    Rate(Direction),

    // Scaling down waits for reporters that are missing.
    Incomplete,
}

impl History {
    // Nobody could tell the demand, so the time without high demand starts
    // again.
    pub(crate) fn interrupt(&mut self) {
        self.complete_since = None;
    }

    pub(crate) fn decide(
        &mut self,
        policy: &Policy,
        count: u16,
        demand: Demand,
        now: Instant,
    ) -> Outcome {
        let up = Duration::from_millis(policy.scale_up_window_ms);
        let down = Duration::from_millis(policy.scale_down_window_ms);
        self.record(count, demand, up.max(down), now);
        let wanted = demand
            .target
            .clamp(policy.min_replicas, policy.max_replicas);
        if demand.waking && count == 0 {
            return Outcome::Set(wanted.clamp(1, MIN_RISE));
        }

        if wanted > count {
            return self.rise(policy, count, up, now);
        }

        if wanted < count {
            return self.fall(policy, count, demand, down, now);
        }

        if demand.target > policy.max_replicas {
            Outcome::AtLimit(Direction::Up)
        } else if demand.target < policy.min_replicas {
            Outcome::AtLimit(Direction::Down)
        } else {
            Outcome::Keep
        }
    }

    fn record(&mut self, count: u16, demand: Demand, window: Duration, now: Instant) {
        self.targets.push_back((now, demand.target));
        trim(&mut self.targets, now, window);
        if self.counts.back().is_none_or(|(_, last)| *last != count) {
            self.counts.push_back((now, count));
        }

        trim(&mut self.counts, now, RATE_INTERVAL);
        if demand.complete {
            self.complete_since.get_or_insert(now);
        } else {
            self.complete_since = None;
        }
    }

    // Up to the lowest target of the window, so a short burst starts nothing.
    fn rise(&self, policy: &Policy, count: u16, window: Duration, now: Instant) -> Outcome {
        let lowest = self.targets_within(window, now).min().unwrap_or(0);
        let wanted = lowest.clamp(policy.min_replicas, policy.max_replicas);
        if wanted <= count || !self.covers(window, now) {
            return Outcome::Window(Direction::Up);
        }

        let base = self.counts.iter().map(|(_, count)| *count).min();
        let base = base.unwrap_or(count).min(count);
        let allowed = wanted.min(base.saturating_add(base.max(MIN_RISE)));
        if allowed > count {
            Outcome::Set(allowed)
        } else {
            Outcome::Rate(Direction::Up)
        }
    }

    // Down to the highest target of the window, and only if nobody who could
    // know of more demand was missing in all of it.
    fn fall(
        &self,
        policy: &Policy,
        count: u16,
        demand: Demand,
        window: Duration,
        now: Instant,
    ) -> Outcome {
        if !demand.complete {
            return Outcome::Incomplete;
        }

        let highest = self.targets_within(window, now).max().unwrap_or(count);
        let wanted = highest.clamp(policy.min_replicas, policy.max_replicas);
        let complete = self
            .complete_since
            .is_some_and(|since| now.duration_since(since) >= window);
        if wanted >= count || !complete {
            return Outcome::Window(Direction::Down);
        }

        let base = self.counts.iter().map(|(_, count)| *count).max();
        let base = base.unwrap_or(count).max(count);
        let allowed = wanted.max(base - (base / 2).max(1));
        if allowed < count {
            Outcome::Set(allowed)
        } else {
            Outcome::Rate(Direction::Down)
        }
    }

    fn targets_within(&self, window: Duration, now: Instant) -> impl Iterator<Item = u16> {
        let first = self
            .targets
            .iter()
            .rposition(|(at, _)| now.duration_since(*at) >= window)
            .unwrap_or(0);
        self.targets.iter().skip(first).map(|(_, target)| *target)
    }

    fn covers(&self, window: Duration, now: Instant) -> bool {
        self.targets
            .front()
            .is_some_and(|(at, _)| now.duration_since(*at) >= window)
    }
}

// Keeps the last entry from before the window, which held at its start.
fn trim(entries: &mut VecDeque<(Instant, u16)>, now: Instant, window: Duration) {
    while entries
        .get(1)
        .is_some_and(|(at, _)| now.duration_since(*at) >= window)
    {
        entries.pop_front();
    }
}

#[cfg(test)]
mod tests;
