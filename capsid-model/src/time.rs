pub use capsid_protocol::time::UnixMillis;

// The UUID in /proc/sys/kernel/random/boot_id.
capsid_core::uuid_id!(BootId);

// Doubling stops here so the shift cannot overflow; `max_ms` caps the delay long before.
const MAX_DOUBLINGS: u32 = 16;

// A delay that starts at `initial_ms` and doubles with each retry up to `max_ms`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    pub initial_ms: u64,

    pub max_ms: u64,
}

impl RetryPolicy {
    // `retry` counts from 1; the first retry waits `initial_ms`.
    pub fn delay_ms(self, retry: u32) -> u64 {
        self.initial_ms
            .saturating_mul(1_u64 << retry.saturating_sub(1).min(MAX_DOUBLINGS))
            .min(self.max_ms)
    }
}
