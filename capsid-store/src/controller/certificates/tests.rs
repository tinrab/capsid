use std::{collections::BTreeSet, time::Duration};

use capsid_core::{
    testing::Result,
    units::{DAY_MS, HOUR_MS, MINUTE_MS},
};
use capsid_host::secret::Keyring;
use capsid_identity::testing::chain;
use capsid_model::{
    ProjectId, RequestId, RouteId, Valid,
    certificate::{AcmeSpec, Binding, CertificateState, EdgeTls},
    edge::RouteSpec,
    profile::{PolicyUpdate, ProfileUpdate},
    project::CreateRequest,
    time::UnixMillis,
};

use super::*;
use crate::{scope::Scope, testing};

const NOW: UnixMillis = UnixMillis::from_ms(1_000);

const DIRECTORY: &str = "https://acme.example/directory";

const CERTIFICATE_TTL: Duration = Duration::from_hours(90 * 24);

fn spec() -> Result<Valid<AcmeSpec>> {
    Ok(Valid::create(AcmeSpec {
        directory: DIRECTORY.to_owned(),
        contact: "ops@example.com".to_owned(),
        agree_terms: true,
        binding: None,
        roots: None,
    })?)
}

fn acme_edge() -> Vec<EdgeTls> {
    vec![EdgeTls {
        acme: true,
        covered: BTreeSet::new(),
    }]
}

// A store with a keyring, an account, and a project that may have any host.
fn store() -> Result<(ControllerStore, Keyring, ProjectId)> {
    let mut store = testing::store()?;
    let keyring = testing::keyring(&mut store)?;
    store.put_acme_account(&keyring, spec()?, NOW)?;
    store.put_profile(
        None,
        &testing::valid_name("customer"),
        &ProfileUpdate {
            policy: PolicyUpdate {
                hosts: Some("any".parse()?),
                ..PolicyUpdate::default()
            },
            ..ProfileUpdate::default()
        },
    )?;
    store.set_scope(Scope::All);
    let project = store
        .create_project(
            &CreateRequest {
                request_id: RequestId::new(),
                path: "acme".into(),
                kind: None,
                profile: Some(testing::valid_name("customer")),
                labels: Default::default(),
            },
            NOW,
        )?
        .id;
    Ok((store, keyring, project))
}

fn route(
    store: &mut ControllerStore,
    project: ProjectId,
    name: &str,
    host: Option<&str>,
) -> Result<RouteId> {
    let spec: RouteSpec = serde_json::from_value(serde_json::json!({
        "host": host,
        "target": {"kind": "service", "service": "web", "port": 80},
    }))?;
    store.set_scope(Scope::Project(project));
    let route = store.put_route(&name.parse()?, Valid::create(spec)?, NOW)?;
    store.set_scope(Scope::All);
    Ok(route.id)
}

fn due(store: &mut ControllerStore, keyring: &Keyring, now: UnixMillis) -> Result<Vec<Due>> {
    Ok(store
        .plan_acme(keyring, &acme_edge(), now)?
        .ok_or("no plan")?
        .due)
}

fn order(host: &str) -> Due {
    Due::Order {
        host: host.to_owned(),
    }
}

fn issue(store: &mut ControllerStore, keyring: &Keyring, host: &str, now: UnixMillis) -> Result {
    let (chain, key) = chain(&[host], now, CERTIFICATE_TTL)?;
    store.record_certificate(
        keyring,
        DIRECTORY,
        host,
        Ordered::Issued {
            chain: &chain,
            key: &key,
        },
        now,
    )?;
    Ok(())
}

fn renewal_id(store: &ControllerStore, host: &str) -> Result<String> {
    let (stored, _) = stored(&store.connection, host)?.ok_or("no certificate")?;
    Ok(stored.renewal_id.ok_or("no renewal ID")?)
}

#[test]
fn test_the_account_needs_an_unsealed_keyring_and_keeps_its_keys() -> Result {
    let mut store = testing::store()?;
    assert!(
        store
            .put_acme_account(&Keyring::default(), spec()?, NOW)
            .is_err()
    );
    let keyring = testing::keyring(&mut store)?;
    let mut with_binding = spec()?.into_inner();
    with_binding.binding = Some(Binding {
        key_id: "kid-1".to_owned(),
        hmac_key: "c2VjcmV0".to_owned(),
    });
    let shown = store.put_acme_account(&keyring, Valid::create(with_binding)?, NOW)?;
    assert_eq!(shown.binding_key_id.as_deref(), Some("kid-1"));
    assert!(!shown.registered);
    assert_eq!(
        store
            .get_acme_account(&Keyring::default(), &acme_edge())?
            .ok_or("gone")?
            .idle
            .as_deref(),
        Some("the keyring is sealed")
    );
    assert_eq!(
        store
            .get_acme_account(&keyring, &[])?
            .ok_or("gone")?
            .idle
            .as_deref(),
        Some(NO_EDGE)
    );

    store.record_registration(&keyring, DIRECTORY, Some("{\"id\":1}"))?;
    let plan = store
        .plan_acme(&keyring, &acme_edge(), NOW)?
        .ok_or("no plan")?;
    assert_eq!(
        plan.credentials.as_deref().map(String::as_str),
        Some("{\"id\":1}")
    );
    assert_eq!(
        plan.binding
            .as_ref()
            .map(|(id, key)| (id.as_str(), key.as_str())),
        Some(("kid-1", "c2VjcmV0"))
    );
    assert!(
        store
            .get_acme_account(&keyring, &acme_edge())?
            .ok_or("gone")?
            .registered
    );

    // A registration for a directory set before doesn't stick.
    store.record_registration(&keyring, "https://old.example/directory", None)?;
    assert!(
        store
            .get_acme_account(&keyring, &acme_edge())?
            .ok_or("gone")?
            .registered
    );

    store.remove_acme_account()?;
    assert!(store.get_acme_account(&keyring, &acme_edge())?.is_none());
    assert!(store.plan_acme(&keyring, &acme_edge(), NOW)?.is_none());
    Ok(())
}

#[test]
fn test_routes_name_the_hosts_to_order() -> Result {
    let (mut store, keyring, project) = store()?;
    route(&mut store, project, "shop", Some("shop.example.com"))?;
    route(&mut store, project, "local", None)?;
    route(&mut store, project, "own", Some("a.covered.example"))?;
    let edges = vec![
        EdgeTls {
            acme: true,
            covered: BTreeSet::new(),
        },
        EdgeTls {
            acme: false,
            covered: BTreeSet::from(["*.covered.example".to_owned()]),
        },
    ];
    let plan = store.plan_acme(&keyring, &edges, NOW)?.ok_or("no plan")?;
    assert_eq!(plan.due, [order("shop.example.com")]);
    let hosts: Vec<String> = store
        .list_certificates()?
        .into_iter()
        .map(|certificate| certificate.host)
        .collect();
    assert_eq!(hosts, ["shop.example.com"]);
    assert_eq!(
        store.get_certificate_state("shop.example.com")?,
        Some(CertificateState::Pending)
    );
    Ok(())
}

#[test]
fn test_without_an_acme_edge_nothing_is_ordered_and_hosts_say_why() -> Result {
    let (mut store, keyring, project) = store()?;
    route(&mut store, project, "shop", Some("shop.example.com"))?;
    let plan = store.plan_acme(&keyring, &[], NOW)?.ok_or("no plan")?;
    assert_eq!(plan.due, []);
    assert_eq!(
        store.find_certificate("shop.example.com")?.error.as_deref(),
        Some(NO_EDGE)
    );
    Ok(())
}

#[test]
fn test_an_issued_certificate_reaches_edges_and_renews_by_lifetime() -> Result {
    let (mut store, keyring, project) = store()?;
    route(&mut store, project, "shop", Some("shop.example.com"))?;
    assert_eq!(due(&mut store, &keyring, NOW)?, [order("shop.example.com")]);
    issue(&mut store, &keyring, "shop.example.com", NOW)?;

    let certificate = store.find_certificate("shop.example.com")?;
    assert_eq!(certificate.state, CertificateState::Ready);
    let renew_at = certificate.renew_at.ok_or("no renewal time")?;
    assert_eq!(renew_at, NOW + CERTIFICATE_TTL / 3 * 2);

    let digest = store
        .edge_table(NOW)?
        .certificates
        .get("shop.example.com")
        .cloned()
        .ok_or("not served")?;
    let issued = store
        .get_edge_certificate(&keyring, "shop.example.com", &digest)?
        .ok_or("no certificate")?;
    assert!(issued.chain.contains("BEGIN CERTIFICATE"));
    assert_ne!(issued.key, Vec::<u8>::new());
    assert!(
        store
            .get_edge_certificate(&keyring, "shop.example.com", "other")?
            .is_none()
    );

    // Renewal information is asked for at once, then the renewal waits.
    let renewal_id = match due(&mut store, &keyring, NOW)?.as_slice() {
        [Due::Check { renewal_id, .. }] => renewal_id.clone(),
        other => return Err(format!("{other:?}").into()),
    };
    store.record_renewal("shop.example.com", &renewal_id, Renewal::Unsupported, NOW)?;
    assert_eq!(due(&mut store, &keyring, NOW.after(HOUR_MS))?, []);

    assert_eq!(
        due(&mut store, &keyring, renew_at)?,
        [Due::Renew {
            host: "shop.example.com".to_owned(),
            replaces: Some(renewal_id),
        }]
    );
    assert_eq!(
        store.get_certificate_state("shop.example.com")?,
        Some(CertificateState::Renewing)
    );

    // A failed renewal keeps serving the certificate.
    store.record_certificate(
        &keyring,
        DIRECTORY,
        "shop.example.com",
        Ordered::Failed("refused"),
        renew_at,
    )?;
    assert!(
        store
            .edge_table(renew_at)?
            .certificates
            .contains_key("shop.example.com")
    );
    Ok(())
}

#[test]
fn test_the_renewal_window_sets_the_renewal_time() -> Result {
    let (mut store, keyring, project) = store()?;
    route(&mut store, project, "shop", Some("shop.example.com"))?;
    due(&mut store, &keyring, NOW)?;
    issue(&mut store, &keyring, "shop.example.com", NOW)?;
    let window = RenewalWindow {
        start: NOW.after(10 * DAY_MS),
        end: NOW.after(11 * DAY_MS),
        ask_again: Duration::from_secs(60),
    };
    let renewal_id = renewal_id(&store, "shop.example.com")?;
    store.record_renewal(
        "shop.example.com",
        &renewal_id,
        Renewal::Window(window),
        NOW,
    )?;
    store.record_renewal("shop.example.com", "stale", Renewal::Unsupported, NOW)?;
    let renew_at = store
        .find_certificate("shop.example.com")?
        .renew_at
        .ok_or("no renewal time")?;
    assert!(window.start <= renew_at && renew_at <= window.end);
    // Asked again after an hour at least, whatever the CA says.
    assert_eq!(due(&mut store, &keyring, NOW.after(MINUTE_MS))?, []);
    assert!(matches!(
        due(&mut store, &keyring, NOW.after(HOUR_MS))?.as_slice(),
        [Due::Check { .. }]
    ));
    Ok(())
}

#[test]
fn test_failed_orders_back_off() -> Result {
    let (mut store, keyring, project) = store()?;
    route(&mut store, project, "shop", Some("shop.example.com"))?;
    let mut now = NOW;
    let mut waits = Vec::new();
    for _ in 0..12 {
        assert_eq!(due(&mut store, &keyring, now)?, [order("shop.example.com")]);
        store.record_certificate(
            &keyring,
            DIRECTORY,
            "shop.example.com",
            Ordered::Failed("no"),
            now,
        )?;
        let certificate = store.find_certificate("shop.example.com")?;
        assert_eq!(certificate.state, CertificateState::Failed);
        let next = certificate.next_try_at.ok_or("no next try")?;
        assert_eq!(due(&mut store, &keyring, next.before(1))?, []);
        waits.push(next.as_ms() - now.as_ms());
        now = next;
    }
    assert_eq!(waits[..3], [MINUTE_MS, 2 * MINUTE_MS, 4 * MINUTE_MS]);
    assert_eq!(waits.last(), Some(&DAY_MS));
    Ok(())
}

#[test]
fn test_renewals_go_first() -> Result {
    let (mut store, keyring, project) = store()?;
    route(&mut store, project, "a", Some("a.example.com"))?;
    route(&mut store, project, "b", Some("b.example.com"))?;
    due(&mut store, &keyring, NOW)?;
    issue(&mut store, &keyring, "b.example.com", NOW)?;
    let renewal_id = renewal_id(&store, "b.example.com")?;
    store.record_renewal("b.example.com", &renewal_id, Renewal::Unsupported, NOW)?;
    let renew_at = store
        .find_certificate("b.example.com")?
        .renew_at
        .ok_or("no renewal time")?;
    let due = due(&mut store, &keyring, renew_at)?;
    assert_eq!(
        due.iter().map(Due::host).collect::<Vec<_>>(),
        ["b.example.com", "a.example.com"]
    );
    assert!(due[0].renews());
    Ok(())
}

#[test]
fn test_a_host_without_routes_loses_its_certificate_after_a_week() -> Result {
    let (mut store, keyring, project) = store()?;
    let id = route(&mut store, project, "shop", Some("shop.example.com"))?;
    due(&mut store, &keyring, NOW)?;
    store.remove_route(id, NOW)?;
    due(&mut store, &keyring, NOW.after(DAY_MS))?;
    assert!(store.find_certificate("shop.example.com").is_ok());
    due(&mut store, &keyring, NOW.after(UNUSED_MS))?;
    assert!(store.find_certificate("shop.example.com").is_err());
    Ok(())
}

#[test]
fn test_a_new_directory_replaces_what_the_old_ca_issued() -> Result {
    let (mut store, keyring, project) = store()?;
    route(&mut store, project, "web", Some("web.example.com"))?;
    due(&mut store, &keyring, NOW)?;
    issue(&mut store, &keyring, "web.example.com", NOW)?;
    let renewal_id = renewal_id(&store, "web.example.com")?;
    store.record_renewal("web.example.com", &renewal_id, Renewal::Unsupported, NOW)?;
    let later = NOW.after(HOUR_MS);
    assert_eq!(due(&mut store, &keyring, later)?, []);

    store.put_acme_account(&keyring, spec()?, later)?;
    assert_eq!(due(&mut store, &keyring, later)?, []);

    let mut moved = spec()?.into_inner();
    moved.directory = "https://other.example/directory".to_owned();
    store.put_acme_account(&keyring, Valid::create(moved)?, later)?;
    // An order from the old directory that ends now changes nothing.
    store.record_certificate(
        &keyring,
        DIRECTORY,
        "web.example.com",
        Ordered::Failed("late"),
        later,
    )?;
    assert_eq!(
        due(&mut store, &keyring, later)?,
        [Due::Renew {
            host: "web.example.com".to_owned(),
            replaces: None,
        }]
    );
    assert_eq!(
        store.get_certificate_state("web.example.com")?,
        Some(CertificateState::Renewing)
    );
    assert!(served(&store.connection, later)?.contains_key("web.example.com"));
    Ok(())
}
