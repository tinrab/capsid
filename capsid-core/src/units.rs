pub const KIB: u64 = 1024;

pub const MIB: u64 = 1024 * KIB;

pub const GIB: u64 = 1024 * MIB;

pub const TIB: u64 = 1024 * GIB;

// For the sizes that are counted in MiB.
pub const MIB_PER_GIB: u32 = 1024;

pub const MIB_PER_TIB: u32 = 1024 * MIB_PER_GIB;

pub const SECOND_MS: u64 = 1000;

pub const SECOND_NANOS: u64 = 1_000_000_000;

pub const MINUTE_MS: u64 = 60 * SECOND_MS;

pub const HOUR_MS: u64 = 60 * MINUTE_MS;

pub const DAY_MS: u64 = 24 * HOUR_MS;

const _: () = assert!(u64::BITS == usize::BITS);

// A byte cap as the `usize` that some APIs take, for constants.
#[expect(
    clippy::cast_possible_truncation,
    reason = "every supported target has a 64-bit `usize`, which the assertion above checks"
)]
pub const fn bytes_usize(bytes: u64) -> usize {
    bytes as usize
}

// Bytes in `count` mebibytes, saturating at `u64::MAX`.
pub fn mib(count: u64) -> u64 {
    count.saturating_mul(MIB)
}
