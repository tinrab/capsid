use capsid_error::Error;

capsid_core::checked_conversions!(Error { to_u64 -> u64 });
