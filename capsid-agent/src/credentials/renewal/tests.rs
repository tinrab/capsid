use super::*;

#[test]
fn test_renewal_comes_at_half_the_remaining_lifetime() {
    let at = UnixMillis::from_ms;
    assert_eq!(
        renew_after(at(1_000), at(601_000)),
        Duration::from_secs(300)
    );
    assert_eq!(renew_after(at(1_000), at(1_000)), RETRY_DELAY);
    assert_eq!(renew_after(at(5_000), at(1_000)), RETRY_DELAY);
}
