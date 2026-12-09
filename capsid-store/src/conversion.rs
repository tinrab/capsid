use capsid_database::StoreError;

capsid_core::checked_conversions!(StoreError { to_i64 -> i64, to_u64 -> u64, to_u32 -> u32, to_u16 -> u16, to_u8 -> u8 });
