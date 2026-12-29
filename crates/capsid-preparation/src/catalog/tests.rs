use std::{fs, path::PathBuf};

use capsid_core::{Category, files, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    PullPolicy, RequestId,
    image::{BUILD_IMAGE, PreparedRecord},
    script::HOST_IMAGE,
};
use capsid_protocol::image::{FailureCategory, ImageDefaults};
use capsid_runtime::testing;
use capsid_store::testing::store;
use tempfile::TempDir;

use super::*;
use crate::{acquisition, testing::guest_assets};

// A catalog root with its artifact directory, and the guest asset bundle.
fn catalog_root(temporary: &TempDir) -> Result<(StateRoot, PathBuf)> {
    let root = StateRoot::new(temporary.path().join("owned"));
    files::private_directory(&root)?;
    files::private_directory(&root.artifacts())?;
    let assets = guest_assets(&root.join("bundle"))?;
    Ok((root, assets))
}

fn open(root: &StateRoot, assets: &Path) -> Result<Controller> {
    Ok(Controller::open(
        root,
        RuntimeMode::Confined,
        testing::drivers(),
        Some(assets),
        BuilderConcurrency::default(),
    )?)
}

#[test]
fn test_import_retries_and_shared_aliases_keep_one_durable_preparation() -> Result {
    let temporary = tempfile::tempdir()?;
    let (root, assets) = catalog_root(&temporary)?;
    let archive = ContentDigest::read(&b"opaque archive"[..])?;
    fs::write(root.artifact(&archive), b"opaque archive")?;
    let mut store = open(&root, &assets)?;
    let request = ImportRequest {
        request_id: RequestId::new(),
        archive,
        name: "first".to_owned(),
        reference: None,
        manifest: None,
        runtime: Runtime::Firecracker,
    };
    let first = store.import(ProjectId::DEFAULT, request.clone())?;
    let alias = store.import(
        ProjectId::DEFAULT,
        ImportRequest {
            request_id: RequestId::new(),
            name: "alias".to_owned(),
            ..request.clone()
        },
    )?;
    assert_eq!(first.id, alias.id);
    assert_eq!(first.attempt, alias.attempt);
    assert_eq!(store.list(None)?.len(), 2);

    // Another project sees neither the names nor the preparation until
    // `default` shares a name: with its subtree, a project below sees it, and
    // with the cluster, every project does.
    let team = ProjectId::new();
    let other = Lineage::top(team);
    let below = Lineage::create(vec![ProjectId::DEFAULT, ProjectId::new()])?;
    let own = Lineage::top(ProjectId::DEFAULT);
    assert!(store.lookup(&other, "first", None).is_err());
    assert!(store.inspection(&other, &first.id.to_string()).is_err());
    assert!(store.list(Some(&other))?.is_empty());
    assert!(store.list(Some(&below))?.is_empty());
    store.share(ProjectId::DEFAULT, "first", Share::Subtree)?;
    assert!(store.lookup(&below, "first", None)?.shared);
    assert!(store.lookup(&other, "first", None).is_err());
    store.share(ProjectId::DEFAULT, "first", Share::Cluster)?;
    let shared = store.lookup(&other, "first", None)?;
    assert!(shared.shared);
    assert!(store.holds(&other, first.id)?);
    assert_eq!(store.list(Some(&other))?.len(), 1);
    assert!(!store.lookup(&own, "first", None)?.shared);
    assert!(
        store
            .share(ProjectId::DEFAULT, "missing", Share::Cluster)
            .is_err()
    );
    store.share(ProjectId::DEFAULT, "first", Share::Private)?;
    assert!(store.lookup(&other, "first", None).is_err());
    assert!(store.lookup(&below, "first", None).is_err());

    // Another project's import of the same archive gets its own preparation,
    // and the first request cannot be replayed from there.
    let own = store.import(
        team,
        ImportRequest {
            request_id: RequestId::new(),
            ..request.clone()
        },
    )?;
    assert_ne!(own.id, first.id);
    assert!(store.import(team, request.clone()).is_err());
    drop(store);
    let mut reopened = open(&root, &assets)?;
    let retry = reopened.import(ProjectId::DEFAULT, request.clone())?;
    assert_eq!(retry.id, first.id);
    assert_eq!(retry.attempt, first.attempt);
    let mut completed = retry.clone();
    completed.state = ready(b"prepared");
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
            ..request
        },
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
    Ok(())
}

fn ready(content: &[u8]) -> State {
    State::Ready {
        image: Box::new(PreparedRecord {
            stored_mib: 1,
            id: ContentDigest::of(content),
            manifest: ContentDigest::of(b"manifest"),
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
    }
}

// Imports `content` as `name` and finishes it, as its builder would.
fn finish_import(
    root: &StateRoot,
    images: &mut Controller,
    name: &str,
    content: &[u8],
) -> Result<PreparationId> {
    finish_import_in(ProjectId::DEFAULT, root, images, name, content)
}

fn finish_import_in(
    project: ProjectId,
    root: &StateRoot,
    images: &mut Controller,
    name: &str,
    content: &[u8],
) -> Result<PreparationId> {
    let archive = ContentDigest::of(content);
    fs::write(root.artifact(&archive), content)?;
    let mut job = images.import(
        project,
        ImportRequest {
            request_id: RequestId::new(),
            archive,
            name: name.to_owned(),
            reference: None,
            manifest: None,
            runtime: Runtime::Firecracker,
        },
    )?;
    job.state = ready(content);
    images.save(&job)?;
    hold_image(root, content)?;
    Ok(job.id)
}

fn hold_image(root: &StateRoot, content: &[u8]) -> Result {
    let manifest = root.image(&ContentDigest::of(content)).manifest();
    fs::create_dir_all(manifest.parent().ok_or("a manifest has a directory")?)?;
    fs::write(manifest, b"{}")?;
    Ok(())
}

#[test]
fn test_image_names_follow_the_lead() -> Result {
    let (here, there) = (tempfile::tempdir()?, tempfile::tempdir()?);
    let (first_root, first_assets) = catalog_root(&here)?;
    let (second_root, second_assets) = catalog_root(&there)?;
    let mut first = open(&first_root, &first_assets)?;
    let mut second = open(&second_root, &second_assets)?;
    let mut store = store()?;
    let own = Lineage::top(ProjectId::DEFAULT);

    store.commits().lead();
    let app = finish_import(&first_root, &mut first, "app", b"app")?;
    let tool = finish_import(&first_root, &mut first, "tool", b"tool")?;
    first.share(ProjectId::DEFAULT, "app", Share::Cluster)?;
    first.reconcile_names(&mut store)?;
    assert_eq!(store.list_named_images()?.len(), 2);
    assert!(
        store
            .referenced_images()?
            .contains(&ContentDigest::of(b"app"))
    );

    // The next leader knows a name once it has the image's files.
    store.commits().lead();
    hold_image(&second_root, b"app")?;
    second.reconcile_names(&mut store)?;
    assert_eq!(second.lookup(&own, "app", None)?.preparation.id, app);
    assert!(
        second
            .lookup(&Lineage::top(ProjectId::new()), "app", None)?
            .shared
    );
    assert!(second.lookup(&own, "tool", None).is_err());
    hold_image(&second_root, b"tool")?;
    second.reconcile_names(&mut store)?;
    let adopted = second.lookup(&own, "tool", None)?.preparation;
    assert_eq!(adopted.id, tool);
    assert_eq!(adopted.cleanup, CleanupState::ResourcesRemoved);

    // It removes one name, changes who sees the other, and adds a third.
    second.evict(&[tool])?;
    second.share(ProjectId::DEFAULT, "app", Share::Private)?;
    finish_import(&second_root, &mut second, "extra", b"extra")?;
    second.reconcile_names(&mut store)?;
    assert_eq!(store.list_named_images()?.len(), 2);

    // The first leader comes back and keeps what it imported meanwhile.
    store.commits().lead();
    hold_image(&first_root, b"extra")?;
    finish_import(&first_root, &mut first, "late", b"late")?;
    first.reconcile_names(&mut store)?;
    assert!(first.lookup(&own, "tool", None).is_err());
    assert!(
        first
            .lookup(&Lineage::top(ProjectId::new()), "app", None)
            .is_err()
    );
    first.lookup(&own, "extra", None)?;
    first.lookup(&own, "late", None)?;
    first.reconcile_names(&mut store)?;
    assert_eq!(store.list_named_images()?.len(), 3);
    Ok(())
}

#[test]
fn test_a_name_moves_to_the_latest_image_once_that_is_ready() -> Result {
    let temporary = tempfile::tempdir()?;
    let (root, assets) = catalog_root(&temporary)?;
    let mut images = open(&root, &assets)?;
    let own = Lineage::top(ProjectId::DEFAULT);
    let first = finish_import(&root, &mut images, "app", b"first")?;
    let start = |images: &mut Controller, content: &[u8]| {
        let archive = ContentDigest::of(content);
        fs::write(root.artifact(&archive), content)?;
        images.import(
            ProjectId::DEFAULT,
            ImportRequest {
                request_id: RequestId::new(),
                archive,
                name: "app".to_owned(),
                reference: None,
                manifest: None,
                runtime: Runtime::Firecracker,
            },
        )
    };

    let mut failed = start(&mut images, b"failed")?;
    images.catalog.move_names()?;
    assert_eq!(images.lookup(&own, "app", None)?.preparation.id, first);
    failed.state = State::Failed {
        reason: "no space".to_owned(),
        category: FailureCategory::ResourceLimit,
    };
    images.save(&failed)?;
    images.catalog.move_names()?;
    assert_eq!(images.lookup(&own, "app", None)?.preparation.id, first);

    // Of two at a time, the one that started last gets the name.
    let slow = start(&mut images, b"slow")?;
    let last = start(&mut images, b"last")?;
    let winner = last.id;
    for (mut job, content) in [(last, b"last"), (slow, b"slow")] {
        job.state = ready(content);
        images.save(&job)?;
        images.catalog.move_names()?;
        assert_eq!(images.lookup(&own, "app", None)?.preparation.id, winner);
    }

    // What runs on the first image can still be committed and started again.
    let earlier = ContentDigest::of(b"first");
    assert_eq!(images.source(&own, &earlier)?.id, first);
    assert!(images.grants(&own, &earlier)?);
    assert!(!images.grants(&Lineage::top(ProjectId::new()), &earlier)?);
    Ok(())
}

#[test]
fn test_a_local_name_is_never_looked_up_at_a_registry() -> Result {
    let temporary = tempfile::tempdir()?;
    let (root, assets) = catalog_root(&temporary)?;
    let mut images = open(&root, &assets)?;
    let own = Lineage::top(ProjectId::DEFAULT);
    finish_import(&root, &mut images, "node", b"node")?;
    let start = |lineage: &Lineage, image: &str| {
        acquisition::select(
            &images,
            lineage,
            image,
            Runtime::Gvisor,
            PullPolicy::Missing,
            RequestId::new(),
        )
    };
    assert!(matches!(start(&own, "node"), Err(error) if error.category() == Category::Conflict));
    assert!(start(&own, "docker.io/library/node").is_ok());
    assert!(start(&Lineage::top(ProjectId::new()), "node").is_ok());
    Ok(())
}

#[test]
fn test_the_build_image_is_named_in_its_project_and_its_name_is_reserved() -> Result {
    let temporary = tempfile::tempdir()?;
    let (root, assets) = catalog_root(&temporary)?;
    // The archives are already in the cache, as after a first use.
    for name in ["buildkit.oci.tar", "capsid-isolate.oci.tar"] {
        fs::write(root.artifact(&ContentDigest::of(name.as_bytes())), name)?;
    }
    let mut store = open(&root, &assets)?;
    let own = Lineage::top(ProjectId::DEFAULT);
    let build = store.asset_image(
        AssetImage::Build,
        ProjectId::DEFAULT,
        Runtime::Firecracker,
        RequestId::new(),
    )?;
    assert!(store.holds(&own, build.id)?);
    assert!(store.lookup(&own, BUILD_IMAGE, None).is_ok());

    let host = store.asset_image(
        AssetImage::ScriptHost,
        ProjectId::DEFAULT,
        Runtime::Firecracker,
        RequestId::new(),
    )?;
    assert!(!store.holds(&own, host.id)?);

    let archive = ContentDigest::read(&b"opaque archive"[..])?;
    fs::write(root.artifact(&archive), b"opaque archive")?;
    for name in [BUILD_IMAGE, HOST_IMAGE] {
        let refused = store.import(
            ProjectId::DEFAULT,
            ImportRequest {
                request_id: RequestId::new(),
                archive: archive.clone(),
                name: name.to_owned(),
                reference: None,
                manifest: None,
                runtime: Runtime::Firecracker,
            },
        );
        assert!(refused.is_err(), "{name} was taken");
    }
    Ok(())
}
