use std::{collections::BTreeSet, time::Duration};

use capsid_core::{testing::Result, units::HOUR_MS};
use capsid_host::secret::Keyring;
use capsid_identity::testing::chain;
use capsid_model::{
    ProjectId, RequestId, RouteId, Valid,
    certificate::{AcmeSpec, CertificateState, EdgeTls},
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

#[test]
fn test_the_account_needs_an_unsealed_keyring() -> Result {
    let mut store = testing::store()?;
    assert!(
        store
            .put_acme_account(&Keyring::default(), spec()?, NOW)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_an_acme_edge_gets_what_only_another_edge_has() -> Result {
    let (mut store, keyring, project) = store()?;
    route(&mut store, project, "shop", Some("shop.example.com"))?;
    let covered = |acme| EdgeTls {
        acme,
        covered: BTreeSet::from(["*.example.com".to_owned()]),
    };
    let mut due = |edges: Vec<EdgeTls>| -> Result<Vec<Due>> {
        Ok(store
            .plan_acme(&keyring, &edges, NOW)?
            .ok_or("no plan")?
            .due)
    };
    assert_eq!(due(vec![covered(true)])?, []);
    let mut edges = acme_edge();
    edges.push(covered(false));
    assert_eq!(due(edges)?, [order("shop.example.com")]);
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
