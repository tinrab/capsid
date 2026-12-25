use std::collections::BTreeMap;

use capsid_core::{Category, testing::Result};

use super::*;

fn object(content: &[u8]) -> Object {
    Object {
        bucket: BucketId::new(),
        key: "reports/a.json".to_owned(),
        digest: ContentDigest::of(content),
        bytes: content.len() as u64,
        content_type: DEFAULT_CONTENT_TYPE.to_owned(),
        metadata: BTreeMap::new(),
        written_at: UnixMillis::from_ms(0),
        request_id: None,
    }
}

#[test]
fn test_bucket_names_have_at_least_three_characters() -> Result {
    assert!(validate_name(&"ab".parse()?).is_err());
    validate_name(&"abc".parse()?)?;
    assert!("v1".parse::<Binding>().is_err());
    assert!("Reports".parse::<Binding>().is_err());
    assert!("daily_reports".parse::<Binding>().is_err());
    assert!("reports-".parse::<Binding>().is_err());
    Ok(())
}

#[test]
fn test_write_conditions() -> Result {
    let current = object(b"one");
    let create = Conditions {
        if_none_match: Some(NoneMatch::Any),
        ..Conditions::default()
    };
    create.admit_write(None)?;
    assert!(matches!(
        create.admit_write(Some(&current)),
        Err(error) if error.category() == Category::PreconditionFailed
    ));

    let swap = Conditions {
        if_match: Some(current.digest.clone()),
        ..Conditions::default()
    };
    swap.admit_write(Some(&current))?;
    assert!(swap.admit_write(None).is_err());
    assert!(swap.admit_write(Some(&object(b"two"))).is_err());
    Conditions::default().admit_write(None)?;
    Ok(())
}
