use capsid_protocol::Error;

capsid_core::checked_conversions!(Error { to_usize -> usize });
