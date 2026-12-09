use capsid_guest::Error;

capsid_core::checked_conversions!(Error { to_i32 -> i32, to_usize -> usize });
