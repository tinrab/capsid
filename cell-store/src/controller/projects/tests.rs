use cell_model::{
    ProjectId, RequestId, Valid,
    project::{CreateRequest, Limit, Quota, UpdateRequest},
    time::UnixMillis,
};

use crate::{
    StoreError,
    testing::{self, Result},
};

fn request(name: &str) -> CreateRequest {
    CreateRequest {
        request_id: RequestId::new(),
        name: name.into(),
        quota: Quota::default(),
        policy: None,
    }
}

#[test]
fn test_projects_are_created_once_and_default_is_fixed() -> Result {
    let mut store = testing::store()?;
    let create = request("team-a");
    let project = store.create_project(&create, UnixMillis::from_ms(1))?;
    assert_eq!(store.create_project(&create, UnixMillis::from_ms(2))?, project);
    assert!(matches!(
        store.create_project(&request("team-a"), UnixMillis::from_ms(3)),
        Err(StoreError::Conflict(_))
    ));
    assert!(store.create_project(&request("default"), UnixMillis::from_ms(3)).is_err());
    assert!(store.create_project(&request("Team"), UnixMillis::from_ms(3)).is_err());
    assert_eq!(store.find_project("default")?.id, ProjectId::DEFAULT);
    assert_eq!(store.find_project(&project.id.to_string())?, project);
    let names: Vec<_> = store
        .list_projects()?
        .into_iter()
        .map(|project| project.name)
        .collect();
    assert_eq!(names, ["default", "team-a"]);
    assert!(store.update_project("default", &UpdateRequest::default()).is_err());
    assert!(store.remove_project("default").is_err());
    Ok(())
}

#[test]
fn test_quota_updates_and_removal_of_an_empty_project() -> Result {
    let mut store = testing::store()?;
    store.create_project(&request("team-a"), UnixMillis::from_ms(1))?;
    let update = UpdateRequest {
        limits: vec![(Limit::Vcpus, Some(8))],
        gpus: Some(true),
        ..UpdateRequest::default()
    };
    let project = store.update_project("team-a", &update)?;
    assert_eq!(project.quota.vcpus, Some(8));
    assert!(project.policy.gpus);
    store.remove_project("team-a")?;
    assert!(store.find_project("team-a").is_err());
    Ok(())
}

#[test]
fn test_names_are_unique_per_project_and_lookups_stay_in_scope() -> Result {
    let mut store = testing::store()?;
    let team = store.create_project(&request("team-a"), UnixMillis::from_ms(1))?;
    let spec = cell_model::volume::Spec {
        runtime: Default::default(),
        filesystem: cell_model::volume::Filesystem::Ext4,
        name: testing::valid_name("data"),
        size_mib: 32,
        uid: 0,
        gid: 0,
    };
    store.set_scope(Some(ProjectId::DEFAULT));
    let default = store.create_volume(RequestId::new(), Valid::create(spec.clone())?)?;
    store.set_scope(Some(team.id));
    let owned = store.create_volume(RequestId::new(), Valid::create(spec.clone())?)?;
    assert!(matches!(
        store.create_volume(RequestId::new(), Valid::create(spec)?),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(store.find_volume("data")?.id, owned.id);
    assert!(store.find_volume(default.id).is_err());
    assert_eq!(store.list_volumes()?.len(), 1);
    assert!(store.remove_project("team-a").is_err());
    store.set_scope(None);
    assert!(matches!(store.find_volume("data"), Err(StoreError::Conflict(_))));
    assert_eq!(store.find_volume(default.id)?.project, ProjectId::DEFAULT);
    assert_eq!(store.list_volumes()?.len(), 2);
    Ok(())
}
