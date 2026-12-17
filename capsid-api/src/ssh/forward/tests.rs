use super::*;

#[test]
fn test_only_the_sandboxs_loopback_ports_are_forwarded() {
    assert_eq!(port("localhost", 8080), NonZeroU16::new(8080));
    assert_eq!(port("127.0.0.1", 5432), NonZeroU16::new(5432));
    assert_eq!(port("::1", 22), NonZeroU16::new(22));
    assert_eq!(port("10.0.0.5", 8080), None);
    assert_eq!(port("db.internal", 5432), None);
    assert_eq!(port("localhost", 0), None);
    assert_eq!(port("localhost", 70_000), None);
}
