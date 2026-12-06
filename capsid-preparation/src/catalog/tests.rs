use std::fs;

use capsid_model::{ARCHITECTURE, RequestId, image::PreparedRecord};
use capsid_protocol::{builder, image::ImageDefaults};
use capsid_runtime::firecracker;

use super::*;
use crate::testing::Result;

#[test]
fn test_import_retries_and_shared_aliases_keep_one_durable_preparation() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = temporary.path().join("owned");
    capsid_host::private_directory(&root)?;
    capsid_host::private_directory(&root.artifacts())?;
    let assets = root.join("bundle");
    capsid_host::private_directory(&assets)?;
    let mut artifacts = serde_json::Map::new();
    for name in ["vmlinux", "builder.ext4", "runtime.ext4", "capsid-agent"] {
        let bytes = name.as_bytes();
        fs::write(assets.join(name), bytes)?;
        artifacts.insert(
            name.to_owned(),
            serde_json::json!({
                "path": name,
                "size_bytes": bytes.len(),
                "digest": ContentDigest::of(bytes),
            }),
        );
    }
    let path = assets.join("builder.json");
    let manifest = serde_json::json!({
        "schema_version": builder::BUNDLE_SCHEMA_VERSION,
        "preparer": builder::PREPARER,
        "builder_protocol_version": builder::VERSION,
        "guest_protocol_version": capsid_protocol::VERSION,
        "architecture": ARCHITECTURE,
        "firecracker_version": firecracker::VERSION,
        "artifacts": artifacts,
    });
    fs::write(&path, serde_json::to_vec(&manifest)?)?;
    let archive = ContentDigest::read(&b"opaque archive"[..])?;
    fs::write(root.artifact(&archive), b"opaque archive")?;
    let drivers = capsid_runtime::testing::drivers;
    let mut store = Controller::open(
        &root,
        RuntimeMode::DiagnosticUnjailed,
        drivers(),
        Some(&path),
        BuilderConcurrency::default(),
    )?;
    let request = ImportRequest {
        request_id: RequestId::new(),
        archive,
        name: "first".to_owned(),
        reference: None,
        manifest: None,
        runtime: Runtime::Firecracker,
    };
    let first = store.import(ProjectId::DEFAULT, request.clone(), true)?;
    let alias = store.import(
        ProjectId::DEFAULT,
        ImportRequest {
            request_id: RequestId::new(),
            name: "alias".to_owned(),
            ..request.clone()
        },
        true,
    )?;
    assert_eq!(first.id, alias.id);
    assert_eq!(first.attempt, alias.attempt);
    assert_eq!(store.list(None)?.len(), 2);

    // Another project sees neither the names nor the preparation until
    // `default` shares a name.
    let team = ProjectId::new();
    assert!(store.lookup(team, "first", None).is_err());
    assert!(store.inspection(team, &first.id.to_string()).is_err());
    assert!(store.list(Some(team))?.is_empty());
    store.share("first", true)?;
    let shared = store.lookup(team, "first", None)?;
    assert!(shared.shared);
    assert!(store.holds(team, first.id)?);
    assert_eq!(store.list(Some(team))?.len(), 1);
    assert!(!store.lookup(ProjectId::DEFAULT, "first", None)?.shared);
    assert!(store.share("missing", true).is_err());
    store.share("first", false)?;
    assert!(store.lookup(team, "first", None).is_err());

    // A digest grants nothing: another project must upload the archive, then
    // gets its own preparation, and cannot replay the first request.
    let named = ImportRequest {
        request_id: RequestId::new(),
        ..request.clone()
    };
    assert!(store.import(team, named.clone(), false).is_err());
    let own = store.import(team, named, true)?;
    assert_ne!(own.id, first.id);
    assert!(store.import(team, request.clone(), true).is_err());
    drop(store);
    let mut reopened = Controller::open(
        &root,
        RuntimeMode::DiagnosticUnjailed,
        drivers(),
        Some(&path),
        BuilderConcurrency::default(),
    )?;
    let retry = reopened.import(ProjectId::DEFAULT, request.clone(), true)?;
    assert_eq!(retry.id, first.id);
    assert_eq!(retry.attempt, first.attempt);
    let mut completed = retry.clone();
    completed.state = State::Ready {
        image: Box::new(PreparedRecord {
            id: ContentDigest::of(b"prepared"),
            manifest: ContentDigest::read(b"manifest".as_slice())?,
            defaults: ImageDefaults {
                entrypoint: vec!["/app".to_owned()],
                command: Vec::new(),
                environment: Default::default(),
                working_directory: "/".to_owned(),
                user: "0".to_owned(),
                stop_signal: "SIGTERM".to_owned(),
            },
            assets: "assets".to_owned(),
            conversion: None,
        }),
        cache_hit: false,
    };
    completed.cleanup = CleanupState::ResourcesRemoved;
    reopened.save(&completed)?;

    // A name in any project keeps its image through a prune, not only
    // names in `default`.
    let team_archive = ContentDigest::read(&b"team archive"[..])?;
    fs::write(root.artifact(&team_archive), b"team archive")?;
    let team = ProjectId::new();
    let mut team_image = reopened.import(
        team,
        ImportRequest {
            request_id: RequestId::new(),
            archive: team_archive,
            name: "team-only".to_owned(),
            ..request.clone()
        },
        true,
    )?;
    let State::Ready { image, .. } = &completed.state else {
        return Err("the fixture preparation is not ready".into());
    };
    let mut team_record = image.clone();
    team_record.id = ContentDigest::of(b"team prepared");
    team_image.state = State::Ready {
        image: team_record,
        cache_hit: false,
    };
    team_image.cleanup = CleanupState::ResourcesRemoved;
    reopened.save(&team_image)?;
    let mut roots = Roots::default();
    reopened.protect(false, &mut roots)?;
    assert!(roots.images.contains(&ContentDigest::of(b"team prepared")));
    assert!(roots.images.contains(&ContentDigest::of(b"prepared")));
    reopened.evict(&[team_image.id])?;

    reopened.evict(&[completed.id, own.id])?;
    assert!(reopened.list(None)?.is_empty());
    let historical = reopened.import(ProjectId::DEFAULT, request.clone(), true)?;
    assert_eq!(historical.id, first.id);
    assert_eq!(historical.availability, Availability::Evicted);
    assert!(matches!(historical.state, State::Ready { .. }));
    let replacement = reopened.import(
        ProjectId::DEFAULT,
        ImportRequest {
            request_id: RequestId::new(),
            ..request.clone()
        },
        true,
    )?;
    assert_ne!(replacement.id, first.id);
    assert_eq!(replacement.availability, Availability::Available);
    assert!(
        reopened
            .import(
                ProjectId::DEFAULT,
                ImportRequest {
                    name: "changed".to_owned(),
                    ..request
                },
                true,
            )
            .is_err()
    );
    Ok(())
}
