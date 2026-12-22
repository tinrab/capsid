use capsid_core::testing::Result;
use capsid_model::oauth::{Authorization, Grant, REQUEST_TTL_MS};

use super::*;
use crate::{
    testing,
    testing::oidc::{provider, session},
};

const NOW: UnixMillis = UnixMillis::from_ms(1_800_000_000_000);

fn authorization(peer: &str) -> Authorization {
    Authorization {
        client: Client {
            id: "https://client.example/metadata.json".to_owned(),
            name: "Client".to_owned(),
            redirect_uris: vec!["https://client.example/callback".to_owned()],
        },
        redirect_uri: "https://client.example/callback".to_owned(),
        state: Some("xyz".to_owned()),
        code_challenge: "challenge".to_owned(),
        resource: "https://capsid.example/v1/mcp".to_owned(),
        issuer: "https://capsid.example".to_owned(),
        project: None,
        browser: "cookie".to_owned(),
        upstream: None,
        person: None,
        peer: Some(peer.to_owned()),
        expires_at: NOW.after(REQUEST_TTL_MS),
    }
}

#[test]
fn test_a_sign_in_is_found_by_each_step_and_its_code_works_once() -> Result {
    let mut store = testing::store()?;
    store.open_authorization("handle", &authorization("192.0.2.1"), NOW)?;
    let Some(pending) = store.find_authorization(SignInKey::Handle, "handle", NOW)? else {
        panic!("a sign-in is found by its handle");
    };
    assert_eq!(
        store.find_authorization(SignInKey::State, "state", NOW)?,
        None
    );
    store.update_authorization(
        &pending,
        &SignInStep {
            state_sha256: Some("state"),
            code_sha256: None,
        },
    )?;
    assert_eq!(
        store.find_authorization(SignInKey::State, "state", NOW)?,
        Some(pending.clone())
    );
    store.update_authorization(
        &pending,
        &SignInStep {
            state_sha256: None,
            code_sha256: Some("code"),
        },
    )?;
    assert_eq!(
        store.find_authorization(SignInKey::State, "state", NOW)?,
        Some(pending.clone()),
        "a later step keeps the earlier digests"
    );
    assert_eq!(
        store.redeem_code("code", NOW)?,
        Some(pending.authorization.clone())
    );
    assert_eq!(store.redeem_code("code", NOW)?, None);
    assert_eq!(
        store.find_authorization(SignInKey::Handle, "handle", NOW)?,
        None
    );
    Ok(())
}

#[test]
fn test_sign_ins_expire_and_one_address_has_a_few_at_once() -> Result {
    let mut store = testing::store()?;
    for index in 0..MAX_REQUESTS_PER_ADDRESS {
        store.open_authorization(&format!("h{index}"), &authorization("192.0.2.1"), NOW)?;
    }
    let refused = store.open_authorization("over", &authorization("192.0.2.1"), NOW);
    assert!(refused.is_err());
    store.open_authorization("other", &authorization("192.0.2.2"), NOW)?;
    let later = NOW.after(REQUEST_TTL_MS);
    assert_eq!(
        store.find_authorization(SignInKey::Handle, "h0", later)?,
        None
    );
    store.open_authorization("again", &authorization("192.0.2.1"), later)?;
    Ok(())
}

#[test]
fn test_a_refresh_token_turns_once_and_an_old_one_ends_the_session() -> Result {
    let (mut store, keyring, project) = testing::keyed_project()?;
    let okta = provider(Some(project))?;
    store.create_oidc(&keyring, &okta, None)?;
    let mut granted = session(okta.id, project, NOW);
    granted.grant = Some(Grant {
        client: "client".to_owned(),
        client_name: "Client".to_owned(),
        resource: "https://capsid.example".to_owned(),
    });
    granted.access_expires_at = Some(NOW.after(1));
    store.open_session(&granted, "first", Some("r1"))?;
    assert_eq!(
        store.authenticate_session(granted.id, "first", NOW)?,
        Some(granted.clone())
    );
    assert_eq!(
        store.authenticate_session(granted.id, "first", NOW.after(1))?,
        None
    );

    let rotation = |client, refresh| Rotation {
        client,
        secret_sha256: "second",
        refresh_sha256: refresh,
        access_expires_at: NOW.after(10),
    };
    assert_eq!(
        store.refresh_session("r1", rotation("other", "r2"), NOW)?,
        Refreshed::Unknown
    );
    let Refreshed::Renewed(renewed) = store.refresh_session("r1", rotation("client", "r2"), NOW)?
    else {
        panic!("the current token renews the session");
    };
    assert_eq!(renewed.access_expires_at, Some(NOW.after(10)));
    assert_eq!(store.authenticate_session(granted.id, "first", NOW)?, None);
    assert!(
        store
            .authenticate_session(granted.id, "second", NOW)?
            .is_some()
    );
    assert_eq!(store.refresh_token_session("r2")?, Some(granted.id));

    assert_eq!(
        store.refresh_session("r1", rotation("client", "r3"), NOW)?,
        Refreshed::Reused
    );
    assert_eq!(store.authenticate_session(granted.id, "second", NOW)?, None);
    assert_eq!(
        store.refresh_session("r2", rotation("client", "r3"), NOW)?,
        Refreshed::Unknown
    );
    assert_eq!(
        store.refresh_session("nothing", rotation("client", "r3"), NOW)?,
        Refreshed::Unknown
    );
    Ok(())
}

#[test]
fn test_a_registration_lasts_while_it_is_used() -> Result {
    let mut store = testing::store()?;
    let client = Client {
        id: "registered".to_owned(),
        name: "Cursor".to_owned(),
        redirect_uris: vec!["http://localhost/callback".to_owned()],
    };
    store.register_client(&client, NOW)?;
    let used = NOW.after(REGISTRATION_TTL_MS - 1);
    assert_eq!(
        store.registered_client("registered", used)?,
        Some(client.clone())
    );
    let other = Client {
        id: "other".to_owned(),
        ..client.clone()
    };
    store.register_client(&other, used.after(REGISTRATION_TTL_MS - 1))?;
    assert_eq!(
        store.registered_client("registered", used.after(REGISTRATION_TTL_MS - 1))?,
        Some(client)
    );
    store.register_client(
        &Client {
            id: "third".to_owned(),
            ..other
        },
        used.after(2 * REGISTRATION_TTL_MS),
    )?;
    assert_eq!(store.registered_client("registered", NOW)?, None);
    Ok(())
}

#[test]
fn test_a_full_table_gives_up_its_idlest_client_without_a_session() -> Result {
    let (mut store, keyring, project) = testing::keyed_project()?;
    let okta = provider(Some(project))?;
    store.create_oidc(&keyring, &okta, None)?;
    let client = |index: u64| Client {
        id: format!("client-{index}"),
        name: "Cursor".to_owned(),
        redirect_uris: vec!["http://localhost/callback".to_owned()],
    };
    for index in 0..MAX_REGISTRATIONS {
        store.register_client(&client(index), NOW.after(index))?;
    }

    let mut granted = session(okta.id, project, NOW);
    granted.grant = Some(Grant {
        client: "client-0".to_owned(),
        client_name: "Cursor".to_owned(),
        resource: "https://capsid.example".to_owned(),
    });
    store.open_session(&granted, "first", Some("r1"))?;

    let later = NOW.after(MAX_REGISTRATIONS);
    store.register_client(&client(MAX_REGISTRATIONS), later)?;
    assert!(store.registered_client("client-0", later)?.is_some());
    assert_eq!(store.registered_client("client-1", later)?, None);
    assert!(store.registered_client("client-2", later)?.is_some());
    Ok(())
}
