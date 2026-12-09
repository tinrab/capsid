use zeroize::Zeroizing;

use super::Credentials;

#[test]
fn test_credentials_become_a_sensitive_basic_header() {
    let header = Credentials {
        username: "user".into(),
        password: Zeroizing::new(b"secret".to_vec()),
    }
    .basic()
    .ok();
    assert!(
        header
            .as_ref()
            .is_some_and(reqwest::header::HeaderValue::is_sensitive)
    );
    assert_eq!(
        header.as_ref().and_then(|value| value.to_str().ok()),
        Some("Basic dXNlcjpzZWNyZXQ=")
    );
    assert!(
        Credentials {
            username: "a:b".into(),
            password: Zeroizing::new(Vec::new()),
        }
        .basic()
        .is_err()
    );
}
