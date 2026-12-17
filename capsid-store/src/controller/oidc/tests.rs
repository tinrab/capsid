use std::slice;

use capsid_core::{Category, testing::Result};
use capsid_model::{
    Name, RequestId, SessionId,
    access::{
        Action, MEMBER, Object, ObjectKind, Principal, Relationship, Subject, SubjectKind,
        SubjectTarget, Verb,
    },
    oidc::{DEFAULT_SESSION_TTL_MS, Session},
    time::UnixMillis,
};

use super::*;
use crate::{Holder, testing};

const NOW: UnixMillis = UnixMillis::from_ms(1_800_000_000_000);

pub(crate) fn provider(project: Option<ProjectId>) -> Result<Provider> {
    Ok(Provider {
        id: OidcId::new(),
        name: Name::create("okta")?,
        project,
        project_name: None,
        issuer: "https://acme.okta.example".to_owned(),
        client_id: "0oa1".to_owned(),
        has_secret: true,
        scopes: Vec::new(),
        name_claim: "email".to_owned(),
        groups_claim: Some("groups".to_owned()),
        domains: Vec::new(),
        roots: None,
        session_ttl_ms: DEFAULT_SESSION_TTL_MS,
        created_at: NOW,
        created_by: Principal::Root,
    })
}

fn target(kind: SubjectKind, name: &str) -> SubjectTarget {
    SubjectTarget {
        kind,
        name: name.to_owned(),
    }
}

#[test]
fn test_a_provider_keeps_its_secret_sealed_and_names_people_and_groups() -> Result {
    let (mut store, keyring, project) = testing::keyed_project()?;
    let okta = provider(Some(project))?;
    store.create_oidc(&keyring, &okta, Some("s3cret"))?;
    let duplicate = store.create_oidc(&keyring, &provider(Some(project))?, None);
    assert_eq!(
        duplicate.map_err(|error| error.category()).err(),
        Some(Category::Conflict)
    );
    assert_eq!(store.find_oidc("okta")?, okta);
    assert_eq!(store.list_oidc()?, slice::from_ref(&okta));
    let (found, secret) = store.sign_in_provider(&keyring, Some(project), "okta")?;
    assert_eq!(found.id, okta.id);
    assert_eq!(
        secret.map(|secret| secret.expose().to_vec()),
        Some(b"s3cret".to_vec())
    );

    let (alice, shown) =
        store.resolve_subject(&target(SubjectKind::Person, "okta/alice@acme.example"))?;
    assert_eq!(shown, "okta/alice@acme.example");
    assert_eq!(
        alice,
        Subject::Person {
            provider: okta.id,
            name: "alice@acme.example".to_owned(),
        }
    );
    let (platform, _) = store.resolve_subject(&target(SubjectKind::Group, "okta/platform"))?;
    assert_eq!(
        store
            .resolve_subject(&target(SubjectKind::Person, "nobody/alice"))
            .map_err(|error| error.category())
            .err(),
        Some(Category::NotFound)
    );

    store.grant(
        RequestId::new(),
        &Relationship {
            object: Object::project(project),
            project: Some(project),
            object_name: None,
            role: MEMBER.into(),
            subject: platform.clone(),
            subject_name: Some("okta/platform".to_owned()),
            created_at: NOW,
            created_by: Principal::Root,
            expires_at: None,
        },
    )?;
    let exec = Action::new(ObjectKind::Instance, Verb::Exec);
    let object = Object::project(project);
    let alone = Holder::of(&alice);
    let groups = [platform.clone()];
    let with_group = Holder {
        subject: &alice,
        groups: &groups,
    };
    assert!(!store.holds(Some(alone), exec, &object, Some(project), NOW)?);
    assert!(store.holds(Some(with_group), exec, &object, Some(project), NOW)?);
    assert!(store.reaches_project(Some(with_group), project, NOW)?);

    let session = Session {
        id: SessionId::new(),
        provider: okta.id,
        provider_name: "okta".to_owned(),
        project: Some(project),
        person: "alice@acme.example".to_owned(),
        groups: vec!["platform".to_owned()],
        created_at: NOW,
        expires_at: NOW.after(DEFAULT_SESSION_TTL_MS),
        revoked_at: None,
        peer: None,
    };
    store.open_session(&session, "digest")?;
    store.remove_oidc("okta")?;
    assert_eq!(store.relationships_of(&platform, NOW)?, []);
    assert_eq!(
        store
            .find_session(session.id)
            .map_err(|error| error.category())
            .err(),
        Some(Category::NotFound)
    );
    Ok(())
}

#[test]
fn test_updates_change_settings_and_reseal_the_secret() -> Result {
    let (mut store, keyring, project) = testing::keyed_project()?;
    store.create_oidc(&keyring, &provider(Some(project))?, None)?;
    let (_, secret) = store.sign_in_provider(&keyring, Some(project), "okta")?;
    assert!(secret.is_none());
    let update = ProviderUpdate {
        client_secret: Some("new".to_owned()),
        groups_claim: Some(String::new()),
        domains: Some(vec!["acme.example".to_owned()]),
        ..ProviderUpdate::default()
    };
    let updated = store.update_oidc(&keyring, "okta", &update)?;
    assert_eq!(updated.groups_claim, None);
    assert_eq!(updated.domains, ["acme.example"]);
    let (_, secret) = store.sign_in_provider(&keyring, Some(project), "okta")?;
    assert_eq!(
        secret.map(|secret| secret.expose().to_vec()),
        Some(b"new".to_vec())
    );
    let bad = ProviderUpdate {
        session_ttl_ms: Some(1),
        ..ProviderUpdate::default()
    };
    assert_eq!(
        store
            .update_oidc(&keyring, "okta", &bad)
            .map_err(|error| error.category())
            .err(),
        Some(Category::InvalidInput)
    );
    Ok(())
}
