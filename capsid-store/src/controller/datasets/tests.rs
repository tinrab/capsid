use std::collections::BTreeMap;

use capsid_core::testing::Result;
use capsid_model::{
    ProjectId, RequestId,
    dataset::{Entry, Manifest, Mount, Selected},
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;

use super::*;
use crate::testing;

const NOW: UnixMillis = UnixMillis::from_ms(1_000);

fn manifest(files: &[(&str, u64)]) -> Manifest {
    let entries: BTreeMap<_, _> = files
        .iter()
        .map(|(name, bytes)| {
            let entry = Entry::File {
                digest: ContentDigest::of(format!("{name} {bytes}").as_bytes()),
                bytes: *bytes,
                executable: false,
            };
            ((*name).to_owned(), entry)
        })
        .collect();
    Manifest { entries }
}

fn pinned(store: &ControllerStore, project: ProjectId, mount: &str) -> Result<Mount> {
    let mut mounts = [mount.parse::<Mount>()?];
    pin(&store.connection, project, &mut mounts)?;
    let [mount] = mounts;
    Ok(mount)
}

#[test]
fn test_a_mount_keeps_the_version_that_was_newest() -> Result {
    let mut store = testing::store()?;
    store.set_scope(Scope::Project(ProjectId::DEFAULT));
    let weights = store.create_dataset(RequestId::new(), &"weights".parse()?, NOW)?;
    assert!(pinned(&store, ProjectId::DEFAULT, "weights=/m").is_err());
    let first = manifest(&[("model", 3 * MIB)]);
    let request = RequestId::new();
    let version = store.publish_dataset(request, weights.id, &first, NOW)?;
    assert_eq!(version.number, 1);
    assert_eq!(
        store.publish_dataset(request, weights.id, &first, NOW)?,
        version
    );
    // The same files again are the same version.
    let again = store.publish_dataset(RequestId::new(), weights.id, &first, NOW)?;
    assert_eq!(again.number, 1);

    let mount = pinned(&store, ProjectId::DEFAULT, "weights=/m")?;
    assert_eq!(mount.version, Selected::Version(1));
    let second = manifest(&[("model", 3 * MIB), ("tokenizer", MIB)]);
    store.publish_dataset(RequestId::new(), weights.id, &second, NOW)?;
    let mut kept = [mount.clone()];
    pin(&store.connection, ProjectId::DEFAULT, &mut kept)?;
    assert_eq!(kept, [mount]);
    let newest = pinned(&store, ProjectId::DEFAULT, "weights=/m")?;
    assert_eq!(newest.version, Selected::Version(2));
    // Both versions have the model, which counts once.
    let project = Scope::Project(ProjectId::DEFAULT);
    assert_eq!(stored_mib(&store.connection, project)?, 4);

    store.remove_dataset(weights.id, Some(1))?;
    assert!(pinned(&store, ProjectId::DEFAULT, "weights:1=/m").is_err());
    store.remove_dataset(weights.id, None)?;
    assert_eq!(stored_mib(&store.connection, project)?, 0);
    Ok(())
}

#[test]
fn test_a_retry_that_published_nothing_new_answers_the_same_after_a_newer_version() -> Result {
    let mut store = testing::store()?;
    store.set_scope(Scope::Project(ProjectId::DEFAULT));
    let weights = store.create_dataset(RequestId::new(), &"weights".parse()?, NOW)?;
    let first = manifest(&[("model", 1)]);
    let version = store.publish_dataset(RequestId::new(), weights.id, &first, NOW)?;
    let request = RequestId::new();
    let unchanged = store.publish_dataset(request, weights.id, &first, NOW)?;
    assert_eq!(unchanged, version);

    let second = manifest(&[("model", 2)]);
    store.publish_dataset(RequestId::new(), weights.id, &second, NOW)?;
    let retried = store.publish_dataset(request, weights.id, &first, NOW)?;
    assert_eq!(retried, version);
    assert_eq!(store.find_dataset(weights.id)?.newest, 2);
    Ok(())
}

#[test]
fn test_a_version_that_an_instance_below_mounts_stays() -> Result {
    let mut store = testing::store()?;
    let team = testing::project(&mut store, "team")?;
    let below = testing::project(&mut store, "team/app")?;
    store.set_scope(Scope::Project(team));
    let weights = store.create_dataset(RequestId::new(), &"weights".parse()?, NOW)?;
    store.publish_dataset(RequestId::new(), weights.id, &manifest(&[("a", 1)]), NOW)?;
    store.publish_dataset(RequestId::new(), weights.id, &manifest(&[("a", 2)]), NOW)?;
    store.share_dataset(weights.id, true)?;

    let mut spec = testing::spec("reader");
    spec.datasets = vec![pinned(&store, below, "weights:2=/m")?];
    store.set_scope(Scope::Project(below));
    store.create_instance(testing::new_instance(RequestId::new(), spec))?;

    store.set_scope(Scope::Project(team));
    let error = store
        .remove_dataset(weights.id, Some(2))
        .err()
        .ok_or("expected an error")?;
    assert!(error.to_string().contains("reader"), "{error}");
    assert!(store.remove_dataset(weights.id, None).is_err());
    store.remove_dataset(weights.id, Some(1))?;
    Ok(())
}

#[test]
fn test_projects_below_read_only_what_is_shared() -> Result {
    let mut store = testing::store()?;
    let team = testing::project(&mut store, "team")?;
    let below = testing::project(&mut store, "team/app")?;
    let other = testing::project(&mut store, "other")?;
    store.set_scope(Scope::Project(team));
    let weights = store.create_dataset(RequestId::new(), &"weights".parse()?, NOW)?;
    store.publish_dataset(RequestId::new(), weights.id, &manifest(&[("a", 1)]), NOW)?;
    assert!(pinned(&store, below, "weights=/m").is_err());
    store.share_dataset(weights.id, true)?;
    let mount = pinned(&store, below, "weights=/m")?;
    assert_eq!(mount.content().map(|(project, _)| project), Some(team));
    assert!(pinned(&store, below, "weights:new=/m").is_err());
    assert!(pinned(&store, other, "weights=/m").is_err());
    // A mount that claims to be found already is looked at again.
    let mut forged = [mount];
    assert!(pin(&store.connection, other, &mut forged).is_err());
    store.share_dataset(weights.id, false)?;
    assert!(pin(&store.connection, below, &mut forged).is_err());
    Ok(())
}

#[test]
fn test_a_limit_counts_only_new_files() -> Result {
    let mut store = testing::store()?;
    store.set_scope(Scope::Project(ProjectId::DEFAULT));
    let weights = store.create_dataset(RequestId::new(), &"weights".parse()?, NOW)?;
    let first = manifest(&[("model", 3 * MIB)]);
    store.publish_dataset(RequestId::new(), weights.id, &first, NOW)?;
    let file = ContentDigest::of(format!("model {}", 3 * MIB).as_bytes());
    let digest = first.digest()?;
    assert!(store.dataset_has_file(ProjectId::DEFAULT, &digest, &file)?);
    assert!(!store.dataset_has_file(ProjectId::new(), &digest, &file)?);
    let huge = manifest(&[("model", 3 * MIB), ("more", 1024 * 1024 * MIB)]);
    let seventeen: Vec<_> = (0..17)
        .map(|n| (format!("f{n}"), 1024 * 1024 * MIB))
        .collect();
    let seventeen: Vec<_> = seventeen.iter().map(|(n, b)| (n.as_str(), *b)).collect();
    store.check_dataset_version(&weights, &huge)?;
    // One version has at most 16 TiB, whatever the project may keep.
    assert!(
        store
            .check_dataset_version(&weights, &manifest(&seventeen))
            .is_err()
    );
    Ok(())
}
