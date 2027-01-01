use super::*;

#[test]
fn test_a_key_hashes_to_the_same_shard_everywhere() {
    assert_eq!(shard_of("room-42", 64), 25);
    assert_eq!(shard_of("room-43", 64), 32);
    assert_eq!(shard_of("a", 1024), 663);
    assert_eq!(shard_of("chat", 7), 0);
    assert_eq!(shard_of("room-42", 1), 0);
}
