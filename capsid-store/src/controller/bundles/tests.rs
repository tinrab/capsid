use capsid_core::testing::Result;
use capsid_model::bundle::{self, Bundle};
use capsid_protocol::ContentDigest;

use crate::{scope::Scope, testing};

#[test]
fn test_pushed_bundles_are_recorded_once_and_removed_by_id() -> Result {
    let mut store = testing::store()?;
    let bundle = Bundle {
        id: ContentDigest::of(b"code"),
        size_bytes: 42,
    };
    store.record_bundle(&bundle)?;
    store.record_bundle(&bundle)?;
    assert_eq!(store.list_bundles()?, vec![bundle.clone()]);

    let removed = store.remove_bundle(&bundle.id)?;
    assert_eq!(removed.bundle, bundle);
    assert!(!removed.held);
    assert_eq!(store.list_bundles()?, []);
    assert!(matches!(
        store.remove_bundle(&bundle.id),
        Err(ref error) if error.is_not_found()
    ));
    Ok(())
}

#[test]
fn test_a_bundle_is_referenced_per_project_and_its_content_outlives_one_removal() -> Result {
    let mut store = testing::store()?;
    let team = testing::project(&mut store, "team-a")?;
    let bundle = Bundle {
        id: ContentDigest::of(b"code"),
        size_bytes: 42,
    };
    let mounts = [bundle::Mount {
        bundle: bundle.id.clone(),
        target: "/app".into(),
    }];
    store.set_scope(Scope::Project(capsid_model::ProjectId::DEFAULT));
    store.record_bundle(&bundle)?;
    super::check(&store.connection, capsid_model::ProjectId::DEFAULT, &mounts)?;
    assert!(matches!(
        super::check(&store.connection, team, &mounts),
        Err(ref error) if error.is_not_found()
    ));
    store.set_scope(Scope::Project(team));
    assert_eq!(store.list_bundles()?, []);
    store.record_bundle(&bundle)?;
    assert!(store.remove_bundle(&bundle.id)?.held);
    store.set_scope(Scope::All);
    assert_eq!(store.list_bundles()?, vec![bundle]);
    Ok(())
}
