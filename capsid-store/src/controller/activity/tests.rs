use capsid_core::testing::Result;
use capsid_model::{
    ProjectId, TokenId,
    access::Principal,
    activity::{Entry, MAX_ENTRIES, RETENTION_MS},
    time::UnixMillis,
};

use crate::{controller::activity::Filter, scope::Scope, testing};

fn entry(at: u64, principal: Principal, project: Option<ProjectId>) -> Entry {
    Entry {
        sequence: 0,
        at: UnixMillis::from_ms(at),
        principal,
        project,
        project_name: None,
        method: "POST".into(),
        route: "/v1/volumes".into(),
        path: "/v1/volumes".into(),
        request_id: None,
        status: 200,
        category: None,
    }
}

fn all() -> Filter {
    Filter {
        limit: u32::MAX,
        ..Filter::default()
    }
}

#[test]
fn test_activity_filters_by_project_token_principal_and_time() -> Result {
    let mut store = testing::store()?;
    let token = Principal::Token {
        id: TokenId::new(),
        name: "ci".into(),
    };
    let other = store
        .create_project(
            &capsid_model::project::CreateRequest {
                request_id: capsid_model::RequestId::new(),
                path: "team-a".into(),
                kind: None,
                profile: None,
                labels: Default::default(),
            },
            UnixMillis::from_ms(1),
        )?
        .id;
    store.record_activity(&entry(10, Principal::Root, Some(ProjectId::DEFAULT)))?;
    store.record_activity(&entry(20, token.clone(), Some(ProjectId::DEFAULT)))?;
    store.record_activity(&entry(30, token.clone(), Some(other)))?;

    let listed = store.list_activity(&all())?;
    assert_eq!(listed.len(), 3);
    assert!(
        listed
            .windows(2)
            .all(|pair| pair[0].sequence < pair[1].sequence)
    );
    assert_eq!(listed[0].project_name.as_deref(), Some("default"));
    assert_eq!(listed[2].project_name.as_deref(), Some("team-a"));

    let project = store.list_activity(&Filter {
        scope: Scope::Project(ProjectId::DEFAULT),
        ..all()
    })?;
    assert_eq!(project.len(), 2);
    let by_token = store.list_activity(&Filter {
        token: listed[1].token(),
        ..all()
    })?;
    assert_eq!(by_token.len(), 2);
    let own = store.list_activity(&Filter {
        scope: Scope::Project(ProjectId::DEFAULT),
        principal: Some(token),
        ..all()
    })?;
    assert_eq!(own.len(), 1);
    assert_eq!(own[0].at, UnixMillis::from_ms(20));
    let recent = store.list_activity(&Filter {
        since: Some(UnixMillis::from_ms(20)),
        limit: 1,
        ..all()
    })?;
    assert_eq!(recent.len(), 1);
    assert_eq!(recent[0].at, UnixMillis::from_ms(30));
    Ok(())
}

#[test]
fn test_activity_drops_entries_past_retention_and_the_row_limit() -> Result {
    let mut store = testing::store()?;
    store.record_activity(&entry(1, Principal::Root, None))?;
    store.record_activity(&entry(RETENTION_MS + 2, Principal::Root, None))?;
    let kept = store.list_activity(&all())?;
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].at, UnixMillis::from_ms(RETENTION_MS + 2));

    // A row at the limit's sequence pushes the older rows out by count.
    store.connection.execute_unreplicated(
        "INSERT INTO activity (sequence, at, principal, record) VALUES (?1, ?2, '{}', ?3)",
        rusqlite::params![
            i64::try_from(MAX_ENTRIES + 1)?,
            i64::try_from(RETENTION_MS)?,
            serde_json::to_string(&entry(RETENTION_MS, Principal::Root, None))?,
        ],
    )?;
    store.record_activity(&entry(RETENTION_MS + 3, Principal::Root, None))?;
    let sequences: Vec<u64> = store
        .list_activity(&all())?
        .iter()
        .map(|entry| entry.sequence)
        .collect();
    assert_eq!(sequences, [MAX_ENTRIES + 1, MAX_ENTRIES + 2]);
    Ok(())
}

#[test]
fn test_records_name_the_principal_that_created_them() -> Result {
    let mut store = testing::store()?;
    let token = Principal::Token {
        id: TokenId::new(),
        name: "ci".into(),
    };
    store.set_actor(Some(token.clone()));
    let created = store
        .create_instance(crate::NewInstance::new(
            capsid_model::RequestId::new(),
            testing::small_spec("web"),
        ))?
        .instance;
    assert_eq!(created.created_by, Some(token));
    store.set_actor(None);
    let automatic = store
        .create_instance(crate::NewInstance::new(
            capsid_model::RequestId::new(),
            testing::small_spec("worker"),
        ))?
        .instance;
    assert_eq!(automatic.created_by, None);
    Ok(())
}
