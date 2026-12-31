use std::{collections::BTreeMap, slice};

use capsid_core::{Category, testing::Result, units::MINUTE_MS};
use capsid_model::{
    NodeId, ProjectId, RequestId, Valid,
    bucket::{BLOB_GONE_MS, CHECK_HOURS, DEFAULT_CONTENT_TYPE, HOLDERS, HeldBlob, NoneMatch},
    drain::{Blocker, DrainRequest, Phase},
    ledger::{self, LedgerReport, Shard, ShardUse, SnapshotObject, SnapshotRef},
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
    for copier in &copiers {
        let copies = store.blob_copies(*copier)?;
        assert_eq!(copies.len(), 1);
        assert_eq!(copies[0].sources, [kept, lost]);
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
fn test_blobs_without_a_holder_dont_keep_others_from_repair() -> Result {
    let (mut store, bucket) = store_with_bucket("reports")?;
    let nodes: Vec<NodeId> = (0..3).map(|_| NodeId::new()).collect();
    let (gone, first, second) = (nodes[0], nodes[1], nodes[2]);
    let put = |store: &mut ControllerStore, content: &str, holder: NodeId| {
        store.put_object(
            bucket.id,
            Valid::create(write(content, content, 3))?,
            &[holder],
            None,
            NOW,
        )
    };
    for index in 0..200 {
        put(&mut store, &format!("gone {index}"), gone)?;
    }

    put(&mut store, "kept", first)?;
    store.place_blobs(&[
        worker(gone, BLOB_GONE_MS),
        worker(first, 0),
        worker(second, 0),
    ])?;
    let copies = store.blob_copies(second)?;
    assert_eq!(copies.len(), 1);
    assert_eq!(copies[0].digest, ContentDigest::of(b"kept"));
    assert_eq!(store.inspect_bucket(bucket.id)?.unreadable, 200);
    Ok(())
}

#[test]
fn test_a_drain_waits_until_others_hold_what_the_worker_had() -> Result {
    let (mut store, bucket) = store_with_bucket("reports")?;
    let nodes: Vec<NodeId> = (0..2).map(|_| NodeId::new()).collect();
    let (drained, other) = (nodes[0], nodes[1]);
    let contacts = testing::online(&nodes);
    let object = Valid::create(write("a", "one", 3))?;
    let held = HeldBlob {
        project: bucket.project,
        digest: object.digest.clone(),
    };
    store.place_blobs(&contacts)?;
    store.put_object(bucket.id, object, &[drained], None, NOW)?;
    store.drain_node(
        drained,
        Valid::create(DrainRequest {
            request_id: RequestId::new(),
            timeout_ms: MINUTE_MS,
        })?,
        NOW,
    )?;
    store.place_blobs(&contacts)?;
    assert_eq!(
        store.blob_holders(bucket.project, None, Some(drained), HOLDERS)?,
        [other]
    );
    assert_eq!(store.blob_copies(other)?[0].sources, [drained]);
    let drain = store.inspect_node_drain(drained, NOW)?;
    assert_eq!(drain.phase, Phase::Draining);
    assert!(matches!(
        drain.blockers[..],
        [Blocker::Objects {
            blobs: 1,
            bytes: 3,
            alone: false,
        }]
    ));

    store.blobs_copied(other, slice::from_ref(&held))?;
    store.place_blobs(&contacts)?;
    assert_eq!(store.blob_sources(bucket.project, &held.digest)?, [other]);
    assert_eq!(
        store.inspect_node_drain(drained, NOW)?.phase,
        Phase::Drained
    );
    Ok(())
}

#[test]
fn test_a_damaged_copy_is_made_again_and_the_last_one_counts_as_unreadable() -> Result {
    let (mut store, bucket) = store_with_bucket("reports")?;
    let mut nodes: Vec<NodeId> = (0..2).map(|_| NodeId::new()).collect();
    nodes.sort();
    let object = Valid::create(write("a", "one", 3))?;
    let held = HeldBlob {
        project: bucket.project,
        digest: object.digest.clone(),
    };
    store.place_blobs(&testing::online(&nodes))?;
    store.put_object(bucket.id, object, &nodes, None, NOW)?;
    let mut due = Vec::new();
    for share in 0..CHECK_HOURS {
        let page = store.blobs_to_check(nodes[0], share, None)?;
        if let Some(last) = page.last() {
            let next = store.blobs_to_check(nodes[0], share, Some(last))?;
            assert_eq!(next, Vec::new());
        }

        due.extend(page);
    }
    assert_eq!(due, slice::from_ref(&held));

    assert_eq!(store.blobs_lost(nodes[0], slice::from_ref(&held))?, [true]);
    store.place_blobs(&testing::online(&nodes))?;
    assert_eq!(store.blob_copies(nodes[0])?[0].sources, [nodes[1]]);
    assert_eq!(store.inspect_bucket(bucket.id)?.unreadable, 0);
    assert_eq!(store.blobs_lost(nodes[1], slice::from_ref(&held))?, [false]);
    assert_eq!(store.inspect_bucket(bucket.id)?.unreadable, 1);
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

// Reports `snapshots` as those `shard` keeps, from its sequencer, at `now`.
fn report_snapshots(
    store: &mut ControllerStore,
    shard: &Shard,
    sequence: u64,
    snapshots: &[u64],
    now: UnixMillis,
) -> Result {
    let report = LedgerReport {
        sequence,
        shards: vec![ShardUse {
            shard: shard.id,
            generation: shard.generation,
            first: 1,
            next: 10,
            epoch: 0,
            holder: None,
            ended: None,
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
            damaged: Vec::new(),
            appends: 0,
            append_bytes: 0,
        }],
    };
    let node = shard.sequencer.ok_or("the shard has no sequencer")?;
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
            keep_snapshots: Some(2),
            ..ledger::Spec::new("pages".parse()?)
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
    let shard = store.find_shard(ledger.id, 0)?;
    let object = |key: &str, etag: String| SnapshotObject {
        bucket: "pages".parse().unwrap_or_else(|_| unreachable!()),
        key: key.to_owned(),
        etag,
    };

    // A missing object, or one with another ETag, is refused and keeps
    // nothing.
    let refused = store.keep_snapshot_objects(
        ledger.id,
        0,
        3,
        &[
            object("page/1", written.etag()),
            object("page/9", written.etag()),
        ],
        NOW,
    );
    assert_eq!(refusal(refused), Some(Category::NotFound));
    let refused =
        store.keep_snapshot_objects(ledger.id, 0, 3, &[object("page/2", written.etag())], NOW);
    assert_eq!(refusal(refused), Some(Category::Conflict));
    store.delete_object(bucket.id, "page/1", &Conditions::default())?;
    store.put_object(
        bucket.id,
        Valid::create(write("page/1", "one", 3))?,
        &[],
        None,
        NOW,
    )?;

    store.keep_snapshot_objects(ledger.id, 0, 3, &[object("page/1", written.etag())], NOW)?;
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
    report_snapshots(&mut store, &shard, 1, &[], NOW)?;
    store.reap_removed(NOW)?;
    assert!(
        store
            .delete_object(bucket.id, "page/1", &Conditions::default())
            .is_err()
    );
    report_snapshots(&mut store, &shard, 2, &[3], later)?;
    store.reap_removed(later)?;
    assert!(
        store
            .delete_object(bucket.id, "page/1", &Conditions::default())
            .is_err()
    );

    // Once newer snapshots push it out, the object is free.
    report_snapshots(&mut store, &shard, 3, &[5, 7], later)?;
    store.put_object(
        bucket.id,
        Valid::create(write("page/1", "new", 3))?,
        &[],
        None,
        NOW,
    )?;

    // Removing the ledger frees what it kept.
    store
        .keep_snapshot_objects(ledger.id, 0, 9, &[object("page/3", written.etag())], NOW)
        .err()
        .ok_or("page/3 has another ETag")?;
    let kept = store.find_object(bucket.id, "page/3")?;
    store.keep_snapshot_objects(ledger.id, 0, 9, &[object("page/3", kept.etag())], NOW)?;
    assert!(
        store
            .delete_object(bucket.id, "page/3", &Conditions::default())
            .is_err()
    );
    store.remove_ledger(ledger.id, RequestId::new(), NOW)?;
    store.delete_object(bucket.id, "page/3", &Conditions::default())?;
    Ok(())
}
