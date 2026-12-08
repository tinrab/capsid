use std::collections::BTreeMap;

use capsid_model::{
    Category, Instance, ObservedState, RequestId,
    issuer::{CredentialState, IssuerSpec, PostgresIssuer},
    time::UnixMillis,
};
use capsid_protocol::{
    ExitOutcome,
    secrets::{CredentialBinding, CredentialsRequest, Part},
};

use crate::{
    ControllerStore, CredentialStep, NewInstance,
    testing::{self, Result, keyring},
};

const ADMIN: &[u8] = b"postgres://admin:hunter2@db.example:5432/orders";

fn issuer(max_live: u16) -> IssuerSpec {
    IssuerSpec::Postgres(PostgresIssuer {
        admin_secret: "orders-admin".into(),
        roles: vec!["readers".into()],
        lease_ms: 600_000,
        max_live,
        guest_address: None,
    })
}

fn setup(max_live: u16) -> Result<(ControllerStore, capsid_host::secret::Keyring)> {
    let mut store = testing::store()?;
    let key = keyring(&mut store)?;
    store.put_secret(
        RequestId::new(),
        &key,
        "orders-admin",
        None,
        ADMIN,
        UnixMillis::now(),
    )?;
    store.put_issuer("orders", issuer(max_live))?;
    Ok((store, key))
}

fn bound(store: &mut ControllerStore, name: &str) -> Result<Instance> {
    let mut spec = testing::small_spec(name);
    spec.secrets.credentials.insert(
        "db".into(),
        CredentialBinding {
            issuer: "orders".into(),
            environment: BTreeMap::from([("DATABASE_URL".into(), Part::Url)]),
        },
    );
    Ok(store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance)
}

fn run(store: &mut ControllerStore, instance: &Instance, observed: ObservedState) -> Result {
    store.observe_instance(instance.id, instance.attempt, observed)?;
    Ok(())
}

fn running() -> ObservedState {
    ObservedState::Running {
        application_ready: true,
        readiness: None,
    }
}

// Runs every due step of the issuer's work as the runner would, failing
// each with `error` when it is set.
fn work(
    store: &mut ControllerStore,
    key: &capsid_host::secret::Keyring,
    wall: UnixMillis,
    error: Option<&str>,
) -> Result<Vec<CredentialStep>> {
    let due = store.credential_work(key, wall, &Default::default(), 8)?;
    let steps = due.iter().map(|work| work.step).collect();
    for work in due {
        store.observe_credential(
            work.id,
            work.step,
            work.valid_until,
            error.map(str::to_owned),
            wall,
        )?;
    }
    Ok(steps)
}

#[test]
fn test_an_attempt_waits_for_its_user_then_gets_it_with_a_url() -> Result {
    let (mut store, key) = setup(10)?;
    let instance = bound(&mut store, "web")?;
    let request = CredentialsRequest::default();
    let wall = UnixMillis::now();

    let waiting = store.deliver_credentials(&key, &instance, &request, wall)?;
    assert!(waiting.values.is_empty());
    assert_eq!(waiting.pending.as_deref(), Some("issuing credential db"));

    // A retried issue, as after a controller failover, sets the same password.
    let first = store.credential_work(&key, wall, &Default::default(), 8)?;
    let again = store.credential_work(&key, wall, &Default::default(), 8)?;
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].step, CredentialStep::Issue);
    assert_eq!(first[0].roles, ["readers"]);
    assert_eq!(first[0].admin.expose(), ADMIN);
    let password = first[0].password.as_ref().ok_or("no password")?;
    let retried = again[0].password.as_ref().ok_or("no password")?;
    assert_eq!(password.expose(), retried.expose());

    assert_eq!(
        work(&mut store, &key, wall, Some("connection refused"))?,
        [CredentialStep::Issue]
    );
    let failing = store.deliver_credentials(&key, &instance, &request, wall)?;
    assert_eq!(
        failing.pending.as_deref(),
        Some("credential db: connection refused")
    );
    // Not due again until the backoff passes.
    assert!(work(&mut store, &key, wall, None)?.is_empty());

    let later = UnixMillis::from_ms(wall.as_ms() + 10_000);
    assert_eq!(
        work(&mut store, &key, later, None)?,
        [CredentialStep::Issue]
    );
    let issued = store.deliver_credentials(&key, &instance, &request, later)?;
    assert_eq!(issued.pending, None);
    let value = &issued.values["db"];
    assert!(value.username.starts_with("capsid_"));
    assert_eq!(
        value.url,
        format!(
            "postgres://{}:{}@db.example:5432/orders",
            value.username, value.password
        )
    );
    assert_eq!(value.password.as_bytes(), password.expose());
    assert_eq!(value.valid_until_ms, later.as_ms() + 600_000);
    Ok(())
}

#[test]
fn test_a_running_attempt_renews_and_an_ended_one_is_revoked_with_retries() -> Result {
    let (mut store, key) = setup(10)?;
    let instance = bound(&mut store, "web")?;
    let wall = UnixMillis::now();
    store.deliver_credentials(&key, &instance, &CredentialsRequest::default(), wall)?;
    work(&mut store, &key, wall, None)?;

    // Half the lease later a running attempt's user is renewed, and a
    // pending one's is not.
    let half = UnixMillis::from_ms(wall.as_ms() + 300_000);
    assert!(work(&mut store, &key, half, None)?.is_empty());
    run(&mut store, &instance, running())?;
    assert_eq!(work(&mut store, &key, half, None)?, [CredentialStep::Renew]);
    let renewed = store.instance_credentials(instance.id)?;
    assert_eq!(
        renewed[0].valid_until,
        Some(UnixMillis::from_ms(half.as_ms() + 600_000))
    );

    run(
        &mut store,
        &instance,
        ObservedState::Stopped {
            outcome: Some(ExitOutcome::Code(0)),
        },
    )?;
    store.sweep_credentials(half)?;
    assert_eq!(
        store.instance_credentials(instance.id)?[0].state,
        CredentialState::Revoking
    );
    assert_eq!(
        work(&mut store, &key, half, Some("timed out"))?,
        [CredentialStep::Revoke]
    );
    let failing = &store.instance_credentials(instance.id)?[0];
    assert_eq!(failing.error.as_deref(), Some("timed out"));
    assert_eq!(failing.failures, 1);
    // Issuers with users left to revoke stay.
    assert_eq!(
        store
            .remove_issuer("orders")
            .err()
            .map(|error| error.category()),
        Some(Category::Conflict)
    );

    let later = UnixMillis::from_ms(half.as_ms() + 10_000);
    assert_eq!(
        work(&mut store, &key, later, None)?,
        [CredentialStep::Revoke]
    );
    let revoked = &store.instance_credentials(instance.id)?[0];
    assert_eq!(revoked.state, CredentialState::Revoked);
    assert_eq!(revoked.error, None);
    assert!(work(&mut store, &key, later, None)?.is_empty());
    Ok(())
}

#[test]
fn test_issuers_cap_their_users_and_hold_their_secret_and_bindings() -> Result {
    let (mut store, key) = setup(1)?;
    let first = bound(&mut store, "first")?;
    let second = bound(&mut store, "second")?;
    let wall = UnixMillis::now();
    store.deliver_credentials(&key, &first, &CredentialsRequest::default(), wall)?;
    let refused = store
        .deliver_credentials(&key, &second, &CredentialsRequest::default(), wall)
        .err()
        .ok_or("a second user was issued")?;
    assert!(
        refused.to_string().contains("already has its 1 users"),
        "{refused}"
    );

    let bound = store
        .remove_issuer("orders")
        .err()
        .ok_or("a bound issuer was removed")?;
    assert!(bound.to_string().contains("still bound by"), "{bound}");
    let secret = store
        .remove_secret("orders-admin")
        .err()
        .ok_or("an issuer's secret was removed")?;
    assert!(secret.to_string().contains("issuers orders"), "{secret}");
    assert!(store.put_issuer("other", issuer(1)).is_ok());
    let missing = IssuerSpec::Postgres(PostgresIssuer {
        admin_secret: "missing".into(),
        roles: Vec::new(),
        lease_ms: 600_000,
        max_live: 1,
        guest_address: None,
    });
    assert!(store.put_issuer("broken", missing).is_err());
    Ok(())
}
