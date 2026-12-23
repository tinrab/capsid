use std::{collections::BTreeMap, num::NonZeroU64};

use super::*;
use crate::Name;

fn binding(value: &str) -> SecretBinding {
    value
        .parse()
        .unwrap_or_else(|error| panic!("{value}: {error}"))
}

fn name(value: &str) -> Name {
    value
        .parse()
        .unwrap_or_else(|error| panic!("{value}: {error}"))
}

#[test]
fn test_bindings_parse_and_print_their_selector_and_reaction() {
    let followed = binding("api-token");
    assert_eq!(followed.secret.as_str(), "api-token");
    assert!(followed.follows());
    assert_eq!(followed.on_change, OnChange::Nothing);
    assert_eq!(followed.to_string(), "api-token");

    let pinned = binding("db.password@3:restart");
    assert_eq!(pinned.revision, NonZeroU64::new(3));
    assert_eq!(pinned.on_change, OnChange::Restart);
    assert_eq!(pinned.selector(), "db.password@3");
    assert_eq!(pinned.to_string(), "db.password@3:restart");

    let signalled = binding("config:HUP");
    assert_eq!(signalled.to_string(), "config:SIGHUP");
    assert_eq!(binding("config:none").to_string(), "config");
    assert_eq!(binding("config:1"), signalled);

    for invalid in [
        "",
        "@3",
        "name@0",
        "name@x",
        "name:reload",
        "a b",
        "a/b",
        "name:",
    ] {
        assert!(invalid.parse::<SecretBinding>().is_err(), "{invalid}");
    }
}

#[test]
fn test_bindings_serialize_as_their_text() -> serde_json::Result<()> {
    let delivery = Delivery {
        environment: BTreeMap::from([("TOKEN".to_owned(), binding("api-token"))]),
        files: BTreeMap::from([("config.json".to_owned(), binding("config@2:SIGUSR1"))]),
        credentials: BTreeMap::from([(
            "db".to_owned(),
            CredentialBinding {
                issuer: name("orders"),
                environment: BTreeMap::from([("DATABASE_URL".to_owned(), Part::Url)]),
            },
        )]),
    };
    let json = serde_json::to_value(&delivery)?;
    assert_eq!(
        json,
        serde_json::json!({
            "environment": {"TOKEN": "api-token"},
            "files": {"config.json": "config@2:SIGUSR1"},
            "credentials": {"db": {"issuer": "orders", "environment": {"DATABASE_URL": "url"}}},
        })
    );
    assert_eq!(serde_json::from_value::<Delivery>(json)?, delivery);
    Ok(())
}

#[test]
fn test_delivery_refuses_signals_on_environment_and_unsafe_file_names() {
    let environment = Delivery {
        environment: BTreeMap::from([("TOKEN".to_owned(), binding("api-token:SIGHUP"))]),
        ..Delivery::default()
    };
    assert!(environment.validate().is_err());

    for name in ["", ".hidden", "a/b", "..", "a b"] {
        let files = Delivery {
            files: BTreeMap::from([(name.to_owned(), binding("config"))]),
            ..Delivery::default()
        };
        assert!(files.validate().is_err(), "{name}");
        let credentials = Delivery {
            credentials: BTreeMap::from([(name.to_owned(), credential("orders"))]),
            ..Delivery::default()
        };
        assert!(credentials.validate().is_err(), "{name}");
    }

    let restart = Delivery {
        environment: BTreeMap::from([("TOKEN".to_owned(), binding("api-token:restart"))]),
        files: BTreeMap::from([("tls.pem".to_owned(), binding("tls:SIGHUP"))]),
        ..Delivery::default()
    };
    assert!(restart.validate().is_ok());

    let many = Delivery {
        credentials: (0..5)
            .map(|index| (format!("db{index}"), credential("orders")))
            .collect(),
        ..Delivery::default()
    };
    assert!(many.validate().is_err());
    for issuer in ["", "a b", "a/b"] {
        let invalid = serde_json::json!({"credentials": {"db": {"issuer": issuer}}});
        assert!(
            serde_json::from_value::<Delivery>(invalid).is_err(),
            "{issuer}"
        );
    }
}

fn credential(issuer: &str) -> CredentialBinding {
    CredentialBinding {
        issuer: name(issuer),
        environment: BTreeMap::new(),
    }
}

#[test]
fn test_environment_values_are_utf8_without_nul() {
    assert!(validate_environment_value(b"value").is_ok());
    assert!(validate_environment_value(b"a\0b").is_err());
    assert!(validate_environment_value(b"\xff").is_err());
    assert!(validate_environment_value(&[b'a'; 4097]).is_err());
}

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
