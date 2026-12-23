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
fn test_keys_are_one_to_1024_bytes_without_nul() {
    assert!(validate_key("").is_err());
    assert!(validate_key("a\0b").is_err());
    assert!(validate_key(&"k".repeat(MAX_KEY_BYTES + 1)).is_err());
    assert!(validate_key("a/../b?c#d").is_ok());
}

#[test]
fn test_metadata_is_bounded_and_printable() {
    let mut metadata = BTreeMap::from([("agent".to_owned(), "7".to_owned())]);
    assert!(validate_metadata("text/plain", &metadata).is_ok());
    metadata.insert("Upper".to_owned(), "x".to_owned());
    assert!(validate_metadata("text/plain", &metadata).is_err());
    let long = BTreeMap::from([("big".to_owned(), "x".repeat(MAX_METADATA_BYTES))]);
    assert!(validate_metadata("text/plain", &long).is_err());
    assert!(validate_metadata("", &BTreeMap::new()).is_err());
}

#[test]
fn test_etags_round_trip_quoted_or_weak() -> Result {
    let digest = ContentDigest::of(b"hello");
    assert_eq!(parse_etag(&etag(&digest))?, digest);
    assert_eq!(parse_etag(&format!("W/{}", etag(&digest)))?, digest);
    assert_eq!(parse_etag(digest.hex())?, digest);
    assert!(parse_etag("\"abc\"").is_err());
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

#[test]
fn test_read_conditions() -> Result {
    let current = object(b"one");
    let cached = Conditions {
        if_none_match: Some(NoneMatch::Digest(current.digest.clone())),
        ..Conditions::default()
    };
    assert_eq!(cached.admit_read(&current)?, Read::NotModified);
    assert_eq!(cached.admit_read(&object(b"two"))?, Read::Body);
    let pinned = Conditions {
        if_match: Some(ContentDigest::of(b"other")),
        ..Conditions::default()
    };
    assert!(matches!(
        pinned.admit_read(&current),
        Err(error) if error.category() == Category::PreconditionFailed
    ));
    Ok(())
}

#[test]
fn test_ranges() -> Result {
    let range = |value| Range::parse(value).map(|range| range.map(|range| range.within(10)));
    assert_eq!(range("bytes=2-4")?.transpose()?, Some((2, 3)));
    assert_eq!(range("bytes=8-")?.transpose()?, Some((8, 2)));
    assert_eq!(range("bytes=-3")?.transpose()?, Some((7, 3)));
    assert_eq!(range("bytes=5-100")?.transpose()?, Some((5, 5)));
    assert!(range("bytes=0-1,4-5")?.is_none());
    assert!(range("bytes=10-")?.transpose().is_err());
    assert!(Range::parse("bytes=4-2").is_err());
    assert!(Range::parse("items=1-2").is_err());
    Ok(())
}

#[test]
fn test_list_queries_are_bounded() {
    assert!(ListQuery::default().validate().is_ok());
    let zero = ListQuery {
        limit: Some(0),
        ..ListQuery::default()
    };
    assert!(zero.validate().is_err());
    let empty = ListQuery {
        delimiter: Some(String::new()),
        ..ListQuery::default()
    };
    assert!(empty.validate().is_err());
}

#[test]
fn test_bindings_parse_access_and_reject_duplicates() -> Result {
    let read: Binding = "logs:read".parse()?;
    assert_eq!(read.access, Access::Read);
    let write: Binding = "reports".parse()?;
    assert_eq!(write.access, Access::Write);
    assert!("logs:append".parse::<Binding>().is_err());
    assert!(Binding::validate_all(&[read.clone(), read]).is_err());
    Ok(())
}
