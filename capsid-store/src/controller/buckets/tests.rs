use std::{collections::BTreeMap, slice};

use capsid_core::{Category, testing::Result, units::MINUTE_MS};
use capsid_model::{
    NodeId, ProjectId, RequestId, Valid,
    bucket::{BLOB_GONE_MS, DEFAULT_CONTENT_TYPE, HOLDERS, HeldBlob, NoneMatch},
    function,
    ledger::{self, Ledger, LedgerReport, LedgerUse, SnapshotObject, SnapshotRef},
    project::Limit,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;

use super::*;
use crate::{WorkerContact, testing};

const NOW: UnixMillis = UnixMillis::from_ms(1_000);

fn refusal<T>(result: capsid_database::Result<T>) -> Option<Category> {
    result.err().map(|error| error.category())
}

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

    let holder = NodeId::new();
    store.put_object(
        bucket.id,
        Valid::create(write("a", "one", 3))?,
        &[holder],
        None,
        NOW,
    )?;
    assert_eq!(store.inspect_bucket(bucket.id)?.objects, 1);
    let digest = ContentDigest::of(b"one");
    assert_eq!(store.blob_sources(bucket.project, &digest)?, vec![holder]);
    store.remove_bucket(bucket.id)?;
    assert!(store.find_bucket(bucket.id).is_err());
    // The holders' rows go once nothing names the blob, and then its copy.
    store.place_blobs(&[])?;
    assert_eq!(
        store.blob_sources(bucket.project, &digest)?,
        Vec::<NodeId>::new()
    );
    let held = HeldBlob {
        project: bucket.project,
        digest,
    };
    assert_eq!(store.blobs_kept(holder, &[held])?, vec![false]);
    Ok(())
}

fn worker(node: NodeId, silent_ms: u64) -> WorkerContact {
    WorkerContact {
        node,
        online: silent_ms == 0,
        silent_ms,
        labels: Default::default(),
        ingress: true,
    }
}

#[test]
fn test_blobs_go_to_three_workers_and_a_lost_holder_is_replaced() -> Result {
    let (mut store, bucket) = store_with_bucket("reports")?;
    assert!(
        store
            .blob_holders(bucket.project, None, None, HOLDERS)
            .is_err()
    );
    let mut nodes: Vec<NodeId> = (0..4).map(|_| NodeId::new()).collect();
    nodes.sort();
    let contacts: Vec<WorkerContact> = nodes.iter().map(|node| worker(*node, 0)).collect();
    store.place_blobs(&contacts)?;

    // A new upload starts on the writer's own worker.
    let writer = nodes[2];
    let chosen = store.blob_holders(bucket.project, None, Some(writer), HOLDERS)?;
    assert_eq!(chosen.len(), HOLDERS);
    assert_eq!(chosen[0], writer);
    let digest = ContentDigest::of(b"one");
    let known = store.blob_holders(bucket.project, Some(&digest), None, HOLDERS)?;
    assert_eq!(
        store.blob_holders(bucket.project, Some(&digest), None, HOLDERS)?,
        known
    );

    let (lost, kept) = (chosen[0], chosen[1]);
    store.put_object(
        bucket.id,
        Valid::create(write("a", "one", 3))?,
        &[lost, kept],
        None,
        NOW,
    )?;
    // A blob that an earlier write left takes those holders first.
    assert_eq!(
        store.blob_holders(bucket.project, Some(&digest), None, HOLDERS)?[..2],
        [lost.min(kept), lost.max(kept)]
    );

    // One holder goes quiet for longer than the gone time: the other
    // workers are asked to copy the blob from those that hold it.
    let quiet: Vec<WorkerContact> = nodes
        .iter()
        .map(|node| worker(*node, if *node == lost { BLOB_GONE_MS } else { 0 }))
        .collect();
    store.place_blobs(&quiet)?;
    let copiers: Vec<NodeId> = nodes
        .iter()
        .copied()
        .filter(|node| *node != lost && *node != kept)
        .collect();
    let held = HeldBlob {
        project: bucket.project,
        digest: digest.clone(),
    };
    let mut sources = vec![lost, kept];
    sources.sort();
    for copier in &copiers {
        let copies = store.blob_copies(*copier)?;
        assert_eq!(copies.len(), 1);
        assert_eq!(copies[0].sources, sources);
        assert_eq!(
            store.blobs_kept(*copier, slice::from_ref(&held))?,
            vec![true]
        );
    }

    for copier in &copiers {
        store.blobs_copied(*copier, slice::from_ref(&held))?;
        assert_eq!(store.blob_copies(*copier)?, Vec::new());
    }

    // With three live holders, the quiet one is forgotten.
    store.place_blobs(&quiet)?;
    assert_eq!(store.blobs_kept(lost, slice::from_ref(&held))?, vec![false]);
    let mut sources = store.blob_sources(bucket.project, &digest)?;
    sources.sort();
    let mut expected = copiers.clone();
    expected.push(kept);
    expected.sort();
    assert_eq!(sources, expected);
    Ok(())
}

#[test]
fn test_conditional_writes_and_their_retries() -> Result {
    let (mut store, bucket) = store_with_bucket("reports")?;
    let mut create = write("lock", "agent 1", 7);
    create.conditions.if_none_match = Some(NoneMatch::Any);
    let create = Valid::create(create)?;
    let request = RequestId::new();
    let first = store.put_object(bucket.id, create.clone(), &[], Some(request), NOW)?;
    // The same request again is its own earlier write, whose answer was lost.
    assert_eq!(
        store.put_object(bucket.id, create.clone(), &[], Some(request), NOW)?,
        first
    );
    let refused = store.put_object(bucket.id, create.clone(), &[], Some(RequestId::new()), NOW);
    assert_eq!(refusal(refused), Some(Category::PreconditionFailed));
    assert!(
        store
            .put_object(bucket.id, create.clone(), &[], None, NOW)
            .is_err()
    );

    let mut swap = write("lock", "agent 2", 7);
    swap.conditions.if_match = Some(ContentDigest::of(b"agent 3"));
    assert!(
        store
            .put_object(bucket.id, Valid::create(swap.clone())?, &[], None, NOW)
            .is_err()
    );
    swap.conditions.if_match = Some(first.digest.clone());
    let swapped = store.put_object(bucket.id, Valid::create(swap)?, &[], None, NOW)?;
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
        store.put_object(
            bucket.id,
            Valid::create(write(key, key, 1))?,
            &[],
            None,
            NOW,
        )?;
    }

    let all = store.list_objects(bucket.id, &Valid::create(ListQuery::default())?)?;
    assert_eq!(all.objects.len(), 7);
    assert_eq!(all.next, None);

    let mut query = ListQuery {
        delimiter: Some("/".to_owned()),
        limit: Some(2),
        ..ListQuery::default()
    };
    let first = store.list_objects(bucket.id, &Valid::create(query.clone())?)?;
    assert_eq!(keys(&first), ["a.txt"]);
    assert_eq!(first.prefixes, ["b/"]);
    // The page ended on a common prefix; the next starts after its keys.
    assert_eq!(first.next.as_deref(), Some("b/"));
    query.after = first.next;
    let second = store.list_objects(bucket.id, &Valid::create(query.clone())?)?;
    assert_eq!(keys(&second), ["d.txt"]);
    assert_eq!(second.prefixes, ["c/"]);
    query.after = second.next;
    let last = store.list_objects(bucket.id, &Valid::create(query.clone())?)?;
    assert_eq!(last.objects, []);
    assert_eq!(last.prefixes, ["e/"]);
    assert_eq!(last.next, None);

    let under = ListQuery {
        prefix: "b/".to_owned(),
        delimiter: Some("/".to_owned()),
        ..ListQuery::default()
    };
    assert_eq!(
        keys(&store.list_objects(bucket.id, &Valid::create(under)?)?),
        ["b/1", "b/2", "b/3"]
    );
    Ok(())
}

#[test]
fn test_copies_share_the_blob_which_counts_once() -> Result {
    let (mut store, bucket) = store_with_bucket("reports")?;
    let logs = store.create_bucket(RequestId::new(), &"logs".parse()?, NOW)?;
    store.put_object(
        bucket.id,
        Valid::create(write("a", "model", 3 * MIB))?,
        &[],
        None,
        NOW,
    )?;
    let copy = CopyObject {
        source_bucket: "reports".parse()?,
        source_key: "a".to_owned(),
        key: "copied".to_owned(),
        content_type: Some("text/plain".to_owned()),
        metadata: None,
        conditions: Conditions::default(),
    };
    let copied = store.copy_object(logs.id, Valid::create(copy)?, None, NOW)?;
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

    store.put_object(
        bucket.id,
        Valid::create(write("a", "model", 3 * MIB))?,
        &[],
        None,
        NOW,
    )?;
    // The same bytes under another key add nothing.
    store.put_object(
        bucket.id,
        Valid::create(write("b", "model", 3 * MIB))?,
        &[],
        None,
        NOW,
    )?;
    let digest = ContentDigest::of(b"other");
    assert!(
        store
            .admit_bucket_object(bucket.id, Some(&digest), Some(2 * MIB))
            .is_err()
    );
    assert!(
        store
            .put_object(
                bucket.id,
                Valid::create(write("c", "other", 2 * MIB))?,
                &[],
                None,
                NOW
            )
            .is_err()
    );
    // A smaller object still fits beside the first.
    store.put_object(
        bucket.id,
        Valid::create(write("c", "small", MIB))?,
        &[],
        None,
        NOW,
    )?;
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
    let refused = store.remove_bucket(bucket.id);
    assert_eq!(refusal(refused), Some(Category::Conflict));
    Ok(())
}

#[test]
fn test_a_function_blocks_the_removal_of_a_bucket_it_binds() -> Result {
    let (mut store, bucket) = store_with_bucket("reports")?;
    let request = Valid::create(function::DeployRequest {
        spec: serde_json::from_value(serde_json::json!({
            "name": "square", "image": "python",
            "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 32}
        }))?,
        lease_ms: None,
    })?;
    let mut sandbox = testing::small_spec("square");
    sandbox.buckets = vec!["reports:read".parse()?];
    let manifest = ContentDigest::of(b"manifest");
    let function = store.deploy_function(&request, manifest, sandbox, NOW)?;

    let refused = store.remove_bucket(bucket.id);
    let error = refused.err().ok_or("expected an error")?;
    assert_eq!(error.category(), Category::Conflict);
    assert!(error.to_string().contains("square"), "{error}");

    store.remove_function(function.id, NOW)?;
    store.finish_function_removal(function.id, NOW)?;
    store.remove_bucket(bucket.id)?;
    Ok(())
}

// Reports `snapshots` as those `ledger` keeps, from its sequencer, at `now`.
fn report_snapshots(
    store: &mut ControllerStore,
    ledger: &Ledger,
    sequence: u64,
    snapshots: &[u64],
    now: UnixMillis,
) -> Result {
    let report = LedgerReport {
        sequence,
        ledgers: vec![LedgerUse {
            ledger: ledger.id,
            generation: ledger.generation,
            first: 1,
            next: 10,
            epoch: 0,
            holder: None,
            stored_bytes: 0,
            snapshots: snapshots
                .iter()
                .map(|index| SnapshotRef {
                    index: *index,
                    size_bytes: 10,
                    digest: ContentDigest::of(b"list"),
                    epoch: 0,
                    holder: None,
                    objects: true,
                })
                .collect(),
            appends: 0,
            append_bytes: 0,
        }],
    };
    let node = ledger.sequencer.ok_or("the ledger has no sequencer")?;
    store.report_ledgers(node, &report, now)?;
    Ok(())
}

#[test]
fn test_objects_a_snapshot_keeps_cannot_change_until_no_snapshot_names_them() -> Result {
    let (mut store, bucket) = store_with_bucket("pages")?;
    let written = store.put_object(
        bucket.id,
        Valid::create(write("page/1", "one", 3))?,
        &[],
        None,
        NOW,
    )?;
    store.put_object(
        bucket.id,
        Valid::create(write("page/2", "two", 3))?,
        &[],
        None,
        NOW,
    )?;
    let ledger = store.create_ledger(
        RequestId::new(),
        Valid::create(ledger::Spec {
            name: "pages".parse()?,
            max_mib: None,
            spread: None,
            keep_snapshots: Some(2),
        })?,
        NOW,
    )?;
    store.assign_ledgers(
        NOW,
        &[WorkerContact {
            node: NodeId::new(),
            online: true,
            silent_ms: 0,
            labels: Default::default(),
            ingress: true,
        }],
    )?;
    let ledger = store.find_ledger(ledger.id)?;
    let object = |key: &str, etag: String| SnapshotObject {
        bucket: "pages".parse().unwrap_or_else(|_| unreachable!()),
        key: key.to_owned(),
        etag,
    };

    // A missing object, or one with another ETag, is refused and keeps
    // nothing.
    let refused = store.keep_snapshot_objects(
        ledger.id,
        3,
        &[
            object("page/1", written.etag()),
            object("page/9", written.etag()),
        ],
        NOW,
    );
    assert_eq!(refusal(refused), Some(Category::NotFound));
    let refused =
        store.keep_snapshot_objects(ledger.id, 3, &[object("page/2", written.etag())], NOW);
    assert_eq!(refusal(refused), Some(Category::Conflict));
    store.delete_object(bucket.id, "page/1", &Conditions::default())?;
    store.put_object(
        bucket.id,
        Valid::create(write("page/1", "one", 3))?,
        &[],
        None,
        NOW,
    )?;

    store.keep_snapshot_objects(ledger.id, 3, &[object("page/1", written.etag())], NOW)?;
    let overwrite = store.put_object(
        bucket.id,
        Valid::create(write("page/1", "new", 3))?,
        &[],
        None,
        NOW,
    );
    assert_eq!(refusal(overwrite), Some(Category::Conflict));
    let delete = store.delete_object(bucket.id, "page/1", &Conditions::default());
    assert_eq!(refusal(delete), Some(Category::Conflict));
    let remove = store.remove_bucket(bucket.id);
    assert_eq!(refusal(remove), Some(Category::Conflict));
    // Another key, and a new key, stay writable.
    store.put_object(
        bucket.id,
        Valid::create(write("page/2", "new", 3))?,
        &[],
        None,
        NOW,
    )?;
    store.put_object(
        bucket.id,
        Valid::create(write("page/3", "new", 3))?,
        &[],
        None,
        NOW,
    )?;

    // A report that doesn't list the snapshot yet keeps it until its
    // upload's grace has passed; one that lists it keeps it after that.
    let later = UnixMillis::from_ms(NOW.as_ms() + 20 * MINUTE_MS);
    report_snapshots(&mut store, &ledger, 1, &[], NOW)?;
    assert!(
        store
            .delete_object(bucket.id, "page/1", &Conditions::default())
            .is_err()
    );
    report_snapshots(&mut store, &ledger, 2, &[3], later)?;
    assert!(
        store
            .delete_object(bucket.id, "page/1", &Conditions::default())
            .is_err()
    );

    // Once newer snapshots push it out, the object is free.
    report_snapshots(&mut store, &ledger, 3, &[5, 7], later)?;
    store.put_object(
        bucket.id,
        Valid::create(write("page/1", "new", 3))?,
        &[],
        None,
        NOW,
    )?;

    // Removing the ledger frees what it kept.
    store
        .keep_snapshot_objects(ledger.id, 9, &[object("page/3", written.etag())], NOW)
        .err()
        .ok_or("page/3 has another ETag")?;
    let kept = store.find_object(bucket.id, "page/3")?;
    store.keep_snapshot_objects(ledger.id, 9, &[object("page/3", kept.etag())], NOW)?;
    assert!(
        store
            .delete_object(bucket.id, "page/3", &Conditions::default())
            .is_err()
    );
    store.remove_ledger(ledger.id, RequestId::new(), NOW)?;
    store.delete_object(bucket.id, "page/3", &Conditions::default())?;
    Ok(())
}
