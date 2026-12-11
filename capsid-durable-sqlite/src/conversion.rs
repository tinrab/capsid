use crate::StorageError;

capsid_core::checked_conversions!(StorageError { to_i32 -> i32, to_usize -> usize });
