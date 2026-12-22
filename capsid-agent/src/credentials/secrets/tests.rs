use std::num::NonZeroU64;

use capsid_core::uuid::Uuid;
use capsid_protocol::{
    SecretId,
    secrets::{HeldSecret, SecretValue},
};

use super::*;

fn delivery(environment: &[(&str, &str)], files: &[(&str, &str)]) -> Result<Delivery> {
    let bindings = |pairs: &[(&str, &str)]| -> Result<BTreeMap<String, _>> {
        pairs
            .iter()
            .map(|(name, binding)| Ok(((*name).to_owned(), binding.parse()?)))
            .collect()
    };
    Ok(Delivery {
        environment: bindings(environment)?,
        files: bindings(files)?,
        ..Delivery::default()
    })
}

fn values(pairs: &[(&str, u64, &[u8])]) -> SecretValues {
    SecretValues {
        values: pairs
            .iter()
            .map(|(selector, revision, value)| {
                (
                    (*selector).to_owned(),
                    SecretValue {
                        held: HeldSecret {
                            id: SecretId::from_uuid(Uuid::nil()),
                            revision: NonZeroU64::new(*revision).unwrap_or(NonZeroU64::MIN),
                        },
                        value: value.to_vec(),
                    },
                )
            })
            .collect(),
    }
}

#[test]
fn test_the_first_reply_sets_the_environment_and_every_file() -> Result<()> {
    let delivery = delivery(
        &[("TOKEN", "api-token"), ("PINNED", "api-token@1")],
        &[("config.json", "config:SIGHUP")],
    )?;
    let reply = values(&[
        ("api-token", 2, b"new"),
        ("api-token@1", 1, b"old"),
        ("config", 1, b"{}"),
    ]);
    let first = changes(&delivery, &reply, true)?;
    assert_eq!(first.environment["TOKEN"], "new");
    assert_eq!(first.environment["PINNED"], "old");
    assert_eq!(first.files, vec![("config.json", b"{}".as_slice())]);
    assert_eq!(first.signals, [] as [Signal; 0]);

    let partial = values(&[("api-token", 2, b"new")]);
    assert!(changes(&delivery, &partial, true).is_err());
    let binary = values(&[
        ("api-token", 2, b"\0"),
        ("api-token@1", 1, b"old"),
        ("config", 1, b"{}"),
    ]);
    assert!(changes(&delivery, &binary, true).is_err());
    Ok(())
}

#[test]
fn test_a_later_revision_rewrites_files_and_signals_once() -> Result<()> {
    let delivery = delivery(
        &[("TOKEN", "config")],
        &[
            ("a.json", "config:SIGHUP"),
            ("b.json", "config:HUP"),
            ("c.json", "other"),
        ],
    )?;
    let reply = values(&[("config", 3, b"{\"v\":3}")]);
    let later = changes(&delivery, &reply, false)?;
    assert!(later.environment.is_empty());
    assert_eq!(
        later
            .files
            .iter()
            .map(|(name, _)| *name)
            .collect::<Vec<_>>(),
        vec!["a.json", "b.json"]
    );
    assert_eq!(later.signals, vec!["SIGHUP".parse::<Signal>()?]);
    Ok(())
}
