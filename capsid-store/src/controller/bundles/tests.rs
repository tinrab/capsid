use capsid_core::testing::Result;
use capsid_database::StoreError;
use capsid_model::bundle::Bundle;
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

    assert!(!store.remove_bundle(&bundle.id)?);
    assert!(store.list_bundles()?.is_empty());
    assert!(matches!(
        store.remove_bundle(&bundle.id),
        Err(StoreError::NotFound { .. })
    ));
    Ok(())
}

#[test]
fn test_a_bundle_is_referenced_per_project_and_its_content_outlives_one_removal() -> Result {
    let mut store = testing::store()?;
    let team = store.create_project(
        &capsid_model::project::CreateRequest {
            request_id: capsid_model::RequestId::new(),
            path: "team-a".into(),
            kind: None,
            profile: None,
            labels: Default::default(),
        },
        capsid_model::time::UnixMillis::from_ms(1),
    )?;
    let bundle = Bundle {
        id: ContentDigest::of(b"code"),
        size_bytes: 42,
    };
    let mounts = [capsid_model::bundle::Mount {
        bundle: bundle.id.clone(),
        target: "/app".into(),
    }];
    store.set_scope(Scope::Project(capsid_model::ProjectId::DEFAULT));
    store.record_bundle(&bundle)?;
    super::check(&store.connection, capsid_model::ProjectId::DEFAULT, &mounts)?;
    assert!(matches!(
        super::check(&store.connection, team.id, &mounts),
        Err(StoreError::NotFound { .. })
    ));
    store.set_scope(Scope::Project(team.id));
    assert!(store.list_bundles()?.is_empty());
    store.record_bundle(&bundle)?;
    assert!(store.remove_bundle(&bundle.id)?);
    store.set_scope(Scope::All);
    assert_eq!(store.list_bundles()?, vec![bundle]);
    Ok(())
}
