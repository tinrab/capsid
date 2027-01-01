use crate::Error;

capsid_core::checked_conversions!(Error { to_i32 -> i32, to_i64 -> i64, to_u32 -> u32 });
