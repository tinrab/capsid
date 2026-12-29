use std::slice;

use capsid_core::{len_u64, testing::Result};
use capsid_host::StateRoot;

use super::*;
use crate::testing::{self, configure};

#[test]
fn test_cached_reuse_holds_its_own_gc_pin_without_a_staging_copy() -> Result {
    let root = tempfile::tempdir()?;
    let cache = configure(&StateRoot::new(root.path()), Some(8192))?;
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
        .ok_or("published artifact was not reusable")?;
    assert!(!reused.staging_file(&object)?.exists());
    let mut guard = cache.lock()?;
    assert_eq!(guard.usage()?.reserved_bytes, 0);
    let mut roots = Roots::default();
    guard.protect(&mut roots)?;
    assert!(roots.objects.contains(&object.digest));
    Ok(())
}

#[test]
fn test_only_the_transfer_that_uploaded_an_object_holds_it() -> Result {
    let root = tempfile::tempdir()?;
    let cache = configure(&StateRoot::new(root.path()), Some(8192))?;
    let object = ObjectSpec {
        digest: ContentDigest::read(b"content".as_slice())?,
        bytes: 7,
    };
    let uploader = TransferId::new();
    let writer = cache.reserve(uploader, vec![object.clone()], None, WriterKind::Transfer)?;
    let source = writer.staging()?.join("input");
    fs::write(&source, b"content")?;
    writer.publish(&object, &source)?;
    assert!(!cache.transfer_holds(uploader, slice::from_ref(&object))?);
    writer.finish()?;
    assert!(cache.transfer_holds(uploader, slice::from_ref(&object))?);
    // The content is cached, but another transfer never sent its bytes.
    assert!(!cache.transfer_holds(TransferId::new(), slice::from_ref(&object))?);
    let other = ObjectSpec {
        digest: ContentDigest::read(b"other".as_slice())?,
        bytes: 5,
    };
    assert!(!cache.transfer_holds(uploader, &[object, other])?);
    Ok(())
}

#[test]
fn test_an_interrupted_copy_is_resumed_and_counted_until_it_is_old() -> Result {
    let root = tempfile::tempdir()?;
    let cache = configure(&StateRoot::new(root.path()), Some(8192))?;
    let object = ObjectSpec {
        digest: ContentDigest::of(b"content"),
        bytes: 7,
    };
    let reserve = || {
        cache.reserve(
            TransferId::new(),
            vec![object.clone()],
            None,
            WriterKind::Transfer,
        )
    };
    let writer = reserve()?;
    let partial = writer.partial(&object)?;
    fs::write(partial.path(), b"cont")?;
    // Two copies at once never write to one file.
    let other = reserve()?;
    assert_ne!(other.partial(&object)?.path(), partial.path());
    drop(other);
    let path = partial.path().to_owned();
    drop(partial);
    let directory = writer.staging()?.to_owned();
    drop(writer);
    capsid_core::poll_until(Duration::from_secs(5), Duration::from_millis(5), || {
        Ok::<_, io::Error>((!directory.exists()).then_some(()))
    })?
    .ok_or("the abandoned writer kept its staging")?;
    assert_eq!(cache.lock()?.usage()?.used_bytes, 4096);

    let writer = reserve()?;
    assert_eq!(cache.lock()?.usage()?.used_bytes, 0);
    let partial = writer.partial(&object)?;
    assert_eq!(fs::read(partial.path())?, b"cont");
    fs::write(partial.path(), b"content")?;
    writer.renew()?;
    writer.publish_partial(&object, &partial)?;
    assert!(!path.exists());
    writer.finish()?;

    let stale = cache.root.cache().partial().join("a".repeat(64));
    let old = SystemTime::now() - 2 * PARTIAL_GRACE;
    File::create(&stale)?.set_modified(old)?;
    cache.lock()?.reap()?;
    assert!(!stale.exists());
    Ok(())
}

#[test]
fn test_room_comes_from_the_images_unused_for_the_longest() -> Result {
    let directory = tempfile::tempdir()?;
    let root = StateRoot::new(directory.path());
    let cache = configure(&root, Some(8 * 4096))?;
    let store = |content: &[u8], age: u64| -> Result<(ContentDigest, ContentDigest)> {
        let (digest, length) = (ContentDigest::of(content), len_u64(content.len()));
        fs::write(root.artifact(&digest), content)?;
        let manifest = testing::manifest(digest.hex(), &digest, length, "/bin/true")?;
        let id = ContentDigest::of(&manifest);
        let image = root.image(&id);
        fs::create_dir(&image)?;
        fs::hard_link(root.artifact(&digest), image.join(digest.hex()))?;
        fs::write(image.manifest(), &manifest)?;
        File::open(image.manifest())?.set_modified(SystemTime::now() - Duration::from_secs(age))?;
        Ok((id, digest))
    };
    let (kept, kept_object) = store(b"used by an instance", 400)?;
    let (oldest, oldest_object) = store(b"not used for long", 300)?;
    let (recent, recent_object) = store(b"ran a moment ago", 5)?;
    // Six blocks are taken: an object and a manifest for each image.
    let incoming = ObjectSpec {
        digest: ContentDigest::of(b"incoming"),
        bytes: 3 * 4096,
    };
    let keep = HashSet::from([kept.clone()]);
    cache.make_room(&keep, slice::from_ref(&incoming))?;
    assert!(root.image(&kept).exists() && root.artifact(&kept_object).exists());
    assert!(!root.image(&oldest).exists() && !root.artifact(&oldest_object).exists());
    assert!(root.image(&recent).exists() && root.artifact(&recent_object).exists());

    cache.mark_used(&recent)?;
    let larger = ObjectSpec {
        bytes: 5 * 4096,
        ..incoming
    };
    cache.make_room(&keep, slice::from_ref(&larger))?;
    assert!(!root.image(&recent).exists());
    assert!(root.image(&kept).exists());
    Ok(())
}
