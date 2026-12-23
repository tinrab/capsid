use crate::error::Error;

capsid_core::checked_conversions!(Error { to_u16 -> u16, to_u32 -> u32, to_usize -> usize });
