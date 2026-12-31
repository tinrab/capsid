use capsid_model::time::UnixMillis;

#[cfg(not(test))]
pub(crate) fn now() -> UnixMillis {
    UnixMillis::now()
}

// The time of a test follows the clock of its runtime, which a simulation
// pauses.
#[cfg(test)]
pub(crate) fn now() -> UnixMillis {
    use std::sync::OnceLock;

    use tokio::time::Instant;

    static START: OnceLock<(Instant, UnixMillis)> = OnceLock::new();

    let now = Instant::now();
    let (start, at) = START.get_or_init(|| (now, UnixMillis::now()));
    let passed = now.saturating_duration_since(*start).as_millis();
    UnixMillis::from_ms(at.as_ms() + u64::try_from(passed).unwrap_or_default())
}
