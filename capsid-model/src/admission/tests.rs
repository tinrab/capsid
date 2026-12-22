use super::*;
use crate::testing::valid_name;

fn spec(target: Target) -> HookSpec {
    HookSpec {
        target,
        operations: [Operation::Deploy].into(),
        mode: Mode::Validate,
        timeout_ms: DEFAULT_TIMEOUT_MS,
        failure: Failure::Deny,
    }
}

#[test]
fn test_a_hook_needs_an_operation_a_bounded_timeout_and_an_https_url() {
    let script = spec(Target::Script {
        script: valid_name("require-labels"),
    });
    assert!(script.validate().is_ok());
    assert!(
        HookSpec {
            operations: BTreeSet::new(),
            ..script.clone()
        }
        .validate()
        .is_err()
    );
    assert!(
        HookSpec {
            timeout_ms: 20_000,
            ..script.clone()
        }
        .validate()
        .is_err()
    );
    for url in [
        "https://hooks.example.com/admit",
        "https://192.0.2.10:8443/admit",
    ] {
        assert!(
            spec(Target::Url { url: url.into() }).validate().is_ok(),
            "{url}"
        );
    }
    for url in [
        "http://hooks.example.com/admit",
        "https://user:secret@hooks.example.com/",
        "https://",
        "https://hooks.example.com/admit#fragment",
        "hooks.example.com",
    ] {
        assert!(
            spec(Target::Url { url: url.into() }).validate().is_err(),
            "{url}"
        );
    }
}

#[test]
fn test_a_reason_is_one_bounded_line() {
    assert_eq!(bounded_reason("no\nnewlines "), "no newlines");
    let long = "é".repeat(MAX_REASON_BYTES);
    let bounded = bounded_reason(&long);
    assert!(bounded.len() <= MAX_REASON_BYTES);
    assert!(bounded.chars().all(|c| c == 'é'));
}
