use capsid_model::time::UnixMillis;

// A worker's report to the leader, which it sends again until the leader has
// taken it, so that nothing counted is lost or counted twice.
pub struct Pending<T> {
    report: Option<(u64, T)>,

    // Starts at the clock, since the leader ignores a sequence number that
    // isn't above the last one it took, also from before a restart.
    next: u64,
}

impl<T> Default for Pending<T> {
    fn default() -> Self {
        Self {
            report: None,
            next: UnixMillis::now().as_ms(),
        }
    }
}

impl<T: Clone> Pending<T> {
    // The report not taken yet, or else a new one that `build` makes for its
    // sequence number, if there is something to report.
    pub fn next(&mut self, build: impl FnOnce(u64) -> Option<T>) -> Option<T> {
        if self.report.is_none() {
            self.report = build(self.next).map(|report| (self.next, report));
            self.next += u64::from(self.report.is_some());
        }
        self.report.as_ref().map(|(_, report)| report.clone())
    }

    pub fn taken(&mut self, sequence: u64) {
        self.report.take_if(|(pending, _)| *pending == sequence);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_report_repeats_until_it_is_taken_and_starts_at_the_clock() {
        let started = UnixMillis::now().as_ms();
        let mut pending = Pending::default();
        assert_eq!(pending.next(|_| None::<u64>), None);
        let first = pending.next(Some);
        assert!(first.is_some_and(|sequence| sequence >= started));
        assert_eq!(pending.next(|_| None), first);

        let sequence = first.unwrap_or_default();
        pending.taken(sequence + 1);
        assert_eq!(pending.next(|_| None), first);
        pending.taken(sequence);
        assert_eq!(pending.next(Some), Some(sequence + 1));
    }
}
