use std::collections::BTreeMap;

use capsid_core::testing::Result;
use capsid_model::{
    InstanceId, ProjectId, RequestId,
    dataset::{Entry, Manifest, Mount},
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
fn test_guests_that_write_the_same_files_each_make_a_version() -> Result {
    let mut store = testing::store()?;
    let team = testing::project(&mut store, "team")?;
    store.set_scope(Scope::Project(team));
    let results = store.create_dataset(RequestId::new(), &"results".parse()?, NOW)?;
    for number in 1..=2 {
        store.set_actor(Some(Principal::Guest {
            instance: InstanceId::new(),
            name: "worker".to_owned(),
            workload: None,
        }));
        let files = manifest(&[("a", 1)]);
        let version = store.publish_dataset(RequestId::new(), results.id, &files, NOW)?;
        assert_eq!(version.number, number);
    }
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
