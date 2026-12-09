use capsid_error::Error;

capsid_core::checked_conversions!(Error { to_u32 -> u32, to_usize -> usize });
