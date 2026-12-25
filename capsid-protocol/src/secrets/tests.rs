use std::num::NonZeroU64;

use super::*;

#[test]
fn test_secret_values_leave_their_bytes_out_of_debug() {
    let value = SecretValue {
        held: HeldSecret {
            id: SecretId::new(),
            revision: NonZeroU64::MIN,
        },
        value: b"hunter2".to_vec(),
    };
    assert!(!format!("{value:?}").contains("hunter2"));
}
