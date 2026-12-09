pub const KIB: u64 = 1024;

pub const MIB: u64 = 1024 * KIB;

pub const GIB: u64 = 1024 * MIB;

pub const SECOND_MS: u64 = 1000;

pub const SECOND_NANOS: u64 = 1_000_000_000;

pub const MINUTE_MS: u64 = 60 * SECOND_MS;

pub const HOUR_MS: u64 = 60 * MINUTE_MS;

pub const DAY_MS: u64 = 24 * HOUR_MS;

// Bytes in `count` mebibytes, saturating at `u64::MAX`.
pub fn mib(count: u64) -> u64 {
    count.saturating_mul(MIB)
}
