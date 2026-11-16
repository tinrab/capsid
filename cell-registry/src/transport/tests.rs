use zeroize::Zeroizing;

use super::{Credentials, base64};

#[test]
fn test_base64_matches_the_standard_alphabet_and_padding() {
    assert_eq!(base64(b""), "");
    assert_eq!(base64(b"f"), "Zg==");
    assert_eq!(base64(b"fo"), "Zm8=");
    assert_eq!(base64(b"foo"), "Zm9v");
    assert_eq!(base64(b"user:p\xffss"), "dXNlcjpw/3Nz");
}

#[test]
fn test_credentials_become_a_sensitive_basic_header() {
    let header = Credentials {
        username: "user".into(),
        password: Zeroizing::new(b"secret".to_vec()),
    }
    .basic()
    .ok();
    assert!(header.as_ref().is_some_and(|value| value.is_sensitive()));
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
