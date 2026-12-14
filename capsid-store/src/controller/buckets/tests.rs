use std::collections::BTreeMap;

use capsid_core::{Category, testing::Result};
use capsid_model::{
    ProjectId, RequestId,
    bucket::{DEFAULT_CONTENT_TYPE, NoneMatch},
    project::Limit,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;

use super::*;
use crate::testing;

fn refusal<T>(result: capsid_database::Result<T>) -> Option<Category> {
    result.err().map(|error| error.category())
}

const NOW: UnixMillis = UnixMillis::from_ms(1_000);

fn write(key: &str, content: &str, bytes: u64) -> Write {
    Write {
        key: key.to_owned(),
        digest: ContentDigest::of(content.as_bytes()),
        bytes,
        content_type: DEFAULT_CONTENT_TYPE.to_owned(),
        metadata: BTreeMap::new(),
        conditions: Conditions::default(),
    }
}

fn store_with_bucket(name: &str) -> Result<(ControllerStore, Bucket)> {
    let mut store = testing::store()?;
    store.set_scope(Scope::Project(ProjectId::DEFAULT));
    let bucket = store.create_bucket(RequestId::new(), &name.parse()?, NOW)?;
    Ok((store, bucket))
}

fn keys(listing: &Listing) -> Vec<&str> {
    listing
        .objects
        .iter()
        .map(|object| object.key.as_str())
        .collect()
}

#[test]
fn test_buckets_are_named_once_and_removed_with_their_objects() -> Result {
    let (mut store, bucket) = store_with_bucket("reports")?;
    let request = RequestId::new();
    let again = store.create_bucket(request, &"logs".parse()?, NOW)?;
    assert_eq!(store.create_bucket(request, &"logs".parse()?, NOW)?, again);
    assert!(
        store
            .create_bucket(RequestId::new(), &"logs".parse()?, NOW)
            .is_err()
    );
    assert!(
        store
            .create_bucket(RequestId::new(), &"ab".parse()?, NOW)
            .is_err()
    );

    store.put_object(bucket.id, &write("a", "one", 3), None, NOW)?;
    assert_eq!(store.inspect_bucket(bucket.id)?.objects, 1);
    assert_eq!(store.bucket_blobs()?.len(), 1);
    store.remove_bucket(bucket.id, RequestId::new())?;
    assert!(store.find_bucket(bucket.id).is_err());
    assert!(store.bucket_blobs()?.is_empty());
    Ok(())
}

#[test]
fn test_conditional_writes_and_their_retries() -> Result {
    let (mut store, bucket) = store_with_bucket("reports")?;
    let mut create = write("lock", "agent 1", 7);
    create.conditions.if_none_match = Some(NoneMatch::Any);
    let request = RequestId::new();
    let first = store.put_object(bucket.id, &create, Some(request), NOW)?;
    // The same request again is its own earlier write, whose answer was lost.
    assert_eq!(
        store.put_object(bucket.id, &create, Some(request), NOW)?,
        first
    );
    let refused = store.put_object(bucket.id, &create, Some(RequestId::new()), NOW);
    assert_eq!(refusal(refused), Some(Category::PreconditionFailed));
    assert!(store.put_object(bucket.id, &create, None, NOW).is_err());

    let mut swap = write("lock", "agent 2", 7);
    swap.conditions.if_match = Some(ContentDigest::of(b"agent 3"));
    assert!(store.put_object(bucket.id, &swap, None, NOW).is_err());
    swap.conditions.if_match = Some(first.digest.clone());
    let swapped = store.put_object(bucket.id, &swap, None, NOW)?;
    assert_eq!(store.find_object(bucket.id, "lock")?, swapped);

    let stale = Conditions {
        if_match: Some(first.digest),
        ..Conditions::default()
    };
    assert!(store.delete_object(bucket.id, "lock", &stale).is_err());
    let deleted = store.delete_object(bucket.id, "lock", &Conditions::default())?;
    assert_eq!(deleted, Some(swapped));
    assert_eq!(
        store.delete_object(bucket.id, "lock", &Conditions::default())?,
        None
    );
    assert_eq!(
        refusal(store.find_object(bucket.id, "lock")),
        Some(Category::NotFound)
    );
    Ok(())
}

#[test]
fn test_lists_page_through_keys_and_common_prefixes() -> Result {
    let (mut store, bucket) = store_with_bucket("reports")?;
    for key in ["a.txt", "b/1", "b/2", "b/3", "c/x/1", "d.txt", "e/1"] {
        store.put_object(bucket.id, &write(key, key, 1), None, NOW)?;
    }

    let all = store.list_objects(bucket.id, &ListQuery::default())?;
    assert_eq!(all.objects.len(), 7);
    assert_eq!(all.next, None);

    let mut query = ListQuery {
        delimiter: Some("/".to_owned()),
        limit: Some(2),
        ..ListQuery::default()
    };
    let first = store.list_objects(bucket.id, &query)?;
    assert_eq!(keys(&first), ["a.txt"]);
    assert_eq!(first.prefixes, ["b/"]);
    // The page ended on a common prefix; the next starts after its keys.
    assert_eq!(first.next.as_deref(), Some("b/"));
    query.after = first.next;
    let second = store.list_objects(bucket.id, &query)?;
    assert_eq!(keys(&second), ["d.txt"]);
    assert_eq!(second.prefixes, ["c/"]);
    query.after = second.next;
    let last = store.list_objects(bucket.id, &query)?;
    assert_eq!(last.objects, []);
    assert_eq!(last.prefixes, ["e/"]);
    assert_eq!(last.next, None);

    let under = ListQuery {
        prefix: "b/".to_owned(),
        delimiter: Some("/".to_owned()),
        ..ListQuery::default()
    };
    assert_eq!(
        keys(&store.list_objects(bucket.id, &under)?),
        ["b/1", "b/2", "b/3"]
    );
    Ok(())
}

#[test]
fn test_copies_share_the_blob_which_counts_once() -> Result {
    let (mut store, bucket) = store_with_bucket("reports")?;
    let logs = store.create_bucket(RequestId::new(), &"logs".parse()?, NOW)?;
    store.put_object(bucket.id, &write("a", "model", 3 * MIB), None, NOW)?;
    let copy = CopyObject {
        source_bucket: "reports".parse()?,
        source_key: "a".to_owned(),
        key: "copied".to_owned(),
        content_type: Some("text/plain".to_owned()),
        metadata: None,
        conditions: Conditions::default(),
    };
    let copied = store.copy_object(logs.id, &copy, None, NOW)?;
    assert_eq!(copied.content_type, "text/plain");
    assert_eq!(copied.digest, ContentDigest::of(b"model"));
    let project = Scope::Project(ProjectId::DEFAULT);
    assert_eq!(stored_mib(&store.connection, project)?, 3);
    // The blob counts for the first bucket alone in the meter.
    let metered: u64 = sizes(&store.connection)?
        .iter()
        .map(|(_, bytes)| bytes)
        .sum();
    assert_eq!(metered, 3 * MIB);
    Ok(())
}

#[test]
fn test_a_quota_refuses_new_bytes_only() -> Result {
    let mut store = testing::store()?;
    let project = testing::limited_project(
        &mut store,
        "limited",
        vec![(Limit::BucketMib, Some(4)), (Limit::Buckets, Some(1))],
    )?;
    store.set_scope(Scope::Project(project.id));
    let bucket = store.create_bucket(RequestId::new(), &"reports".parse()?, NOW)?;
    let refused = store.create_bucket(RequestId::new(), &"logs".parse()?, NOW);
    assert_eq!(refusal(refused), Some(Category::QuotaExceeded));

    store.put_object(bucket.id, &write("a", "model", 3 * MIB), None, NOW)?;
    // The same bytes under another key add nothing.
    store.put_object(bucket.id, &write("b", "model", 3 * MIB), None, NOW)?;
    let digest = ContentDigest::of(b"other");
    assert!(
        store
            .admit_bucket_object(bucket.id, Some(&digest), Some(2 * MIB))
            .is_err()
    );
    assert!(
        store
            .put_object(bucket.id, &write("c", "other", 2 * MIB), None, NOW)
            .is_err()
    );
    // An overwrite with smaller bytes fits once the old ones go.
    store.put_object(bucket.id, &write("c", "small", MIB), None, NOW)?;
    Ok(())
}

#[test]
fn test_bindings_pin_the_bucket_and_block_its_removal() -> Result {
    let (mut store, bucket) = store_with_bucket("reports")?;
    let mut bindings = ["reports:read".parse::<Binding>()?];
    pin(&store.connection, ProjectId::DEFAULT, &mut bindings)?;
    assert_eq!(bindings[0].bucket, Some(bucket.id));
    assert!(check(&store.connection, ProjectId::DEFAULT, &["missing".parse()?]).is_err());

    let mut spec = testing::spec("reader");
    spec.buckets = bindings.to_vec();
    store.create_instance(testing::new_instance(RequestId::new(), spec))?;
    let refused = store.remove_bucket(bucket.id, RequestId::new());
    assert_eq!(refusal(refused), Some(Category::Conflict));
    Ok(())
}
