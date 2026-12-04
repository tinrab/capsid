use super::*;

type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

#[test]
fn test_cached_reuse_holds_its_own_gc_pin_without_a_staging_copy() -> Result {
    let root = tempfile::tempdir()?;
    for name in ["artifacts", "images"] {
        capsid_host::private_directory(&root.path().join(name))?;
    }
    let cache = ArtifactCache::configure(root.path(), Some(8192))?;
    let object = ObjectSpec {
        digest: ContentDigest::read(b"content".as_slice())?,
        bytes: 7,
    };
    let initial = TransferId::new();
    let writer = cache.reserve(initial, vec![object.clone()], None, WriterKind::Transfer)?;
    let source = writer.staging()?.join("input");
    fs::write(&source, b"content")?;
    writer.publish(&object, &source)?;
    writer.finish()?;
    cache.lock()?.consume(initial)?;
    let reused = cache
        .reuse(TransferId::new(), &object)?
        .ok_or_else(|| io::Error::other("published artifact was not reusable"))?;
    assert!(
        !reused
            .staging()?
            .join(format!("{}.tmp", object.digest.hex()))
            .exists()
    );
    let mut guard = cache.lock()?;
    assert_eq!(guard.usage()?.reserved_bytes, 0);
    let mut roots = Roots::default();
    guard.protect(&mut roots)?;
    assert!(roots.objects.contains(&object.digest));
    Ok(())
}

#[test]
fn test_registry_batch_reserves_every_object_and_keeps_upload_limits() -> Result {
    let temporary = tempfile::tempdir()?;
    fs::create_dir(temporary.path().artifacts())?;
    fs::create_dir(temporary.path().images())?;
    let cache = ArtifactCache::configure(temporary.path(), Some(2 * 1024 * 1024))?;
    let objects = (0..386)
        .map(|index| {
            let bytes = format!("source-object-{index}");
            Ok(ObjectSpec {
                digest: ContentDigest::read(bytes.as_bytes())?,
                bytes: bytes.len() as u64,
            })
        })
        .collect::<io::Result<Vec<_>>>()?;
    assert!(
        cache
            .reserve(
                TransferId::new(),
                objects.clone(),
                None,
                WriterKind::Preparation
            )
            .is_err()
    );
    assert!(
        cache
            .reserve(
                TransferId::new(),
                objects[..5].to_vec(),
                None,
                WriterKind::Transfer
            )
            .is_err()
    );
    let writer = cache.reserve(
        TransferId::new(),
        objects[..385].to_vec(),
        None,
        WriterKind::Preparation,
    )?;
    let usage = cache.lock()?.usage()?;
    assert_eq!(usage.reserved_objects, 385);
    assert_eq!(usage.reserved_bytes, 385 * 4096);
    let path = writer.staging()?.join("source");
    fs::write(&path, "source-object-0")?;
    writer.publish(&objects[0], &path)?;
    let usage = cache.lock()?.usage()?;
    assert_eq!(usage.objects, 1);
    assert_eq!(usage.reserved_objects, 384);
    assert_eq!(usage.used_bytes + usage.reserved_bytes, 385 * 4096);
    assert!(
        cache
            .reserve(
                TransferId::new(),
                vec![ObjectSpec {
                    digest: ContentDigest::read(b"another".as_slice())?,
                    bytes: 1024 * 1024
                }],
                None,
                WriterKind::Transfer
            )
            .is_err_and(|error| error.category() == Category::StorageFull)
    );
    Ok(())
}

#[test]
fn test_receipt_expiry_and_dead_owners_release_reservations_without_reaping_live_builders() -> Result
{
    let root = tempfile::tempdir()?;
    for name in ["artifacts", "images"] {
        capsid_host::private_directory(&root.path().join(name))?;
    }
    let cache = ArtifactCache::configure(root.path(), Some(8192))?;
    let object = ObjectSpec {
        digest: ContentDigest::read(b"one".as_slice())?,
        bytes: 3,
    };
    let writer = cache.reserve(
        TransferId::new(),
        vec![object.clone()],
        None,
        WriterKind::Preparation,
    )?;
    let directory = writer.staging()?.to_owned();
    let path = directory.join("record.json");
    let mut lease: CacheLease = capsid_host::read_json(&path)?;
    if let LeaseState::Writing { deadline_ms, .. } = &mut lease.state {
        *deadline_ms = 0;
    }
    {
        let mut guard = cache.lock()?;
        capsid_host::atomic_json(&path, &lease)?;
        guard.reap()?;
        assert_eq!(guard.usage()?.reserved_bytes, 4096);
        assert!(directory.exists());
        if let LeaseState::Writing { owner, .. } = &mut lease.state {
            owner.start_ticks += 1;
        }
        capsid_host::atomic_json(&path, &lease)?;
        guard.reap()?;
        assert_eq!(guard.usage()?.reserved_bytes, 0);
        assert!(!directory.exists());
    }
    drop(writer);
    let writer = cache.reserve(TransferId::new(), vec![object], None, WriterKind::Transfer)?;
    let directory = writer.staging()?.to_owned();
    let receipt = writer.finish()?;
    let mut guard = cache.lock()?;
    let mut lease: CacheLease = capsid_host::read_json(&directory.join("record.json"))?;
    lease.state = LeaseState::Ready { expires_ms: 0 };
    capsid_host::atomic_json(&directory.join("record.json"), &lease)?;
    let orphan = cache
        .directory()
        .join("leases")
        .join(Uuid::new_v4().to_string());
    capsid_host::private_directory(&orphan)?;
    guard.reap()?;
    assert!(!directory.exists() && !orphan.exists());
    assert_eq!(guard.usage()?.leases, 0);
    guard.consume(receipt.transfer)?;
    Ok(())
}

#[test]
fn test_reservations_bound_concurrent_writers_and_publication_preserves_existing_inodes() -> Result
{
    let root = tempfile::tempdir()?;
    for name in ["artifacts", "images"] {
        capsid_host::private_directory(&root.path().join(name))?;
    }
    let cache = ArtifactCache::configure(root.path(), Some(16 * 1024))?;
    let transfer = TransferId::new();
    let object = ObjectSpec {
        digest: ContentDigest::read(b"one".as_slice())?,
        bytes: 3,
    };
    let first = cache.reserve(transfer, vec![object.clone()], None, WriterKind::Transfer)?;
    assert_eq!(cache.lock()?.usage()?.reserved_bytes, 4096);
    assert!(
        cache
            .reserve(
                TransferId::new(),
                vec![ObjectSpec {
                    digest: ContentDigest::read(b"another".as_slice())?,
                    bytes: 14 * 1024
                }],
                None,
                WriterKind::Transfer
            )
            .is_err()
    );
    let source = root.path().join("source");
    fs::write(&source, b"one")?;
    first.publish(&object, &source)?;
    let target = root.path().artifact(&object.digest);
    let inode = target.metadata()?.ino();
    first.finish()?;
    assert_eq!(cache.lock()?.usage()?.used_bytes, 4096);
    assert_eq!(cache.lock()?.usage()?.reserved_bytes, 0);
    let second = cache.reserve(
        TransferId::new(),
        vec![object.clone()],
        None,
        WriterKind::Transfer,
    )?;
    second.publish(&object, &source)?;
    assert_eq!(target.metadata()?.ino(), inode);
    second.finish()?;
    let linked = root.path().images().join("a".repeat(64));
    capsid_host::private_directory(&linked)?;
    fs::hard_link(target, linked.join(object.digest.hex()))?;
    assert_eq!(cache.lock()?.usage()?.used_bytes, 4096);
    cache.lock()?.consume(transfer)?;
    assert_eq!(cache.lock()?.usage()?.leases, 1);
    Ok(())
}

#[test]
fn test_only_the_transfer_that_uploaded_an_object_holds_it() -> Result {
    let root = tempfile::tempdir()?;
    for name in ["artifacts", "images"] {
        capsid_host::private_directory(&root.path().join(name))?;
    }
    let cache = ArtifactCache::configure(root.path(), Some(8192))?;
    let object = ObjectSpec {
        digest: ContentDigest::read(b"content".as_slice())?,
        bytes: 7,
    };
    let uploader = TransferId::new();
    let writer = cache.reserve(uploader, vec![object.clone()], None, WriterKind::Transfer)?;
    let source = writer.staging()?.join("input");
    fs::write(&source, b"content")?;
    writer.publish(&object, &source)?;
    assert!(!cache.transfer_holds(uploader, std::slice::from_ref(&object))?);
    writer.finish()?;
    assert!(cache.transfer_holds(uploader, std::slice::from_ref(&object))?);
    // The content is cached, but another transfer never sent its bytes.
    assert!(!cache.transfer_holds(TransferId::new(), std::slice::from_ref(&object))?);
    let other = ObjectSpec {
        digest: ContentDigest::read(b"other".as_slice())?,
        bytes: 5,
    };
    assert!(!cache.transfer_holds(uploader, &[object, other])?);
    Ok(())
}
