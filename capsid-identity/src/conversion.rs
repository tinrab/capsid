use crate::Error;

capsid_core::checked_conversions!(Error { to_i64 -> i64, to_u32 -> u32, to_u64 -> u64 });
