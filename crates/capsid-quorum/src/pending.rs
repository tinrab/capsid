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
    // The report that wasn't taken yet.
    pub fn waiting(&self) -> Option<T> {
        self.report.as_ref().map(|(_, report)| report.clone())
    }

    // The report not taken yet, or else a new one that `build` makes for its
    // sequence number, if there is something to report.
    pub fn next(&mut self, build: impl FnOnce(u64) -> Option<T>) -> Option<T> {
        if self.report.is_none() {
            self.report = build(self.next).map(|report| (self.next, report));
            self.next += u64::from(self.report.is_some());
        }
        self.waiting()
    }

    pub fn taken(&mut self, sequence: u64) {
        self.report.take_if(|(pending, _)| *pending == sequence);
    }
}
