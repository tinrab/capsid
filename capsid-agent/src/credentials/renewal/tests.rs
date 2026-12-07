use super::*;

#[test]
fn test_renewal_comes_at_half_the_remaining_lifetime() {
    assert_eq!(renew_after(1_000, 601_000), Duration::from_secs(300));
    assert_eq!(renew_after(1_000, 1_000), RETRY);
    assert_eq!(renew_after(5_000, 1_000), RETRY);
}
