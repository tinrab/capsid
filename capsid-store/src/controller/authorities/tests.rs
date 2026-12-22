use capsid_core::{
    Category,
    testing::Result,
    units::{DAY_MS, HOUR_MS},
};
use capsid_identity::testing::signing_request;
use capsid_model::{
    Name,
    access::{MEMBER, Object, Principal, Relationship, Subject, SubjectKind, SubjectTarget},
    ca::{CertificateKind, Kind},
};

use super::*;
use crate::testing;

const NOW: UnixMillis = UnixMillis::from_ms(1_800_000_000_000);

fn create(store: &mut ControllerStore, keyring: &Keyring) -> Result<Authority> {
    Ok(store.create_ca(
        keyring,
        Valid::create(AuthoritySpec {
            name: "internal".parse()?,
            kind: Kind::Tls,
            domains: vec!["internal.acme.example".to_owned()],
            principals: Vec::new(),
            default_lifetime_ms: None,
            max_lifetime_ms: None,
        })?,
        NOW,
    )?)
}

fn names(names: &[&str]) -> IssueRequest {
    IssueRequest {
        names: names.iter().map(|name| (*name).to_owned()).collect(),
        csr: None,
        lifetime_seconds: None,
    }
}

#[test]
fn test_an_authority_issues_for_its_domains_only() -> Result {
    let (mut store, keyring, project) = testing::keyed_project()?;
    let authority = create(&mut store, &keyring)?;
    let issued = store.issue_ca_certificate(
        &keyring,
        Scope::Project(project),
        "internal",
        &names(&["api.internal.acme.example"]),
        NOW,
    )?;
    assert!(issued.key.is_some());
    assert_eq!(issued.bundle, authority.root()?.certificate);
    assert_eq!(issued.expires_at_ms, NOW.after(DAY_MS).as_ms());

    let outside = store.issue_ca_certificate(
        &keyring,
        Scope::Project(project),
        "internal",
        &names(&["bank.example"]),
        NOW,
    );
    assert_eq!(
        outside.map_err(|error| error.category()).err(),
        Some(Category::PermissionDenied)
    );
    let long = IssueRequest {
        lifetime_seconds: Some(365 * 24 * 3600),
        ..names(&["api.internal.acme.example"])
    };
    assert!(
        store
            .issue_ca_certificate(&keyring, Scope::Project(project), "internal", &long, NOW)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_a_request_is_signed_for_the_names_it_asks() -> Result {
    let (mut store, keyring, project) = testing::keyed_project()?;
    create(&mut store, &keyring)?;
    let request = IssueRequest {
        csr: Some(signing_request(&["db.internal.acme.example"])?),
        ..IssueRequest::default()
    };
    let issued =
        store.issue_ca_certificate(&keyring, Scope::Project(project), "internal", &request, NOW)?;
    assert!(issued.key.is_none());

    let outside = IssueRequest {
        csr: Some(signing_request(&["db.other.example"])?),
        ..IssueRequest::default()
    };
    assert!(
        store
            .issue_ca_certificate(&keyring, Scope::Project(project), "internal", &outside, NOW)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_a_rotation_keeps_the_old_root_trusted_for_the_longest_lifetime() -> Result {
    let (mut store, keyring, _) = testing::keyed_project()?;
    let first = create(&mut store, &keyring)?;
    let request = RequestId::new();
    let rotated = store.rotate_ca(&keyring, "internal", request, NOW)?;
    assert_eq!(rotated.root()?.number, 2);
    assert_eq!(
        store.rotate_ca(&keyring, "internal", request, NOW)?,
        rotated
    );
    let old = &first.root()?.certificate;
    assert_eq!(
        rotated.bundle(NOW),
        format!("{}{old}", rotated.root()?.certificate)
    );
    let later = NOW.after(rotated.max_lifetime_ms);
    assert_eq!(rotated.bundle(later), rotated.root()?.certificate);

    let again = store.rotate_ca(&keyring, "internal", RequestId::new(), later)?;
    assert_eq!(
        again
            .roots
            .iter()
            .map(|root| root.number)
            .collect::<Vec<_>>(),
        [3, 2]
    );
    Ok(())
}

#[test]
fn test_a_project_key_rotation_moves_root_keys_and_they_still_sign() -> Result {
    let (mut store, keyring, project) = testing::keyed_project()?;
    create(&mut store, &keyring)?;
    let root = keyring.root()?;
    store.rotate_project_key(&root, project)?;
    assert_eq!(store.keyring_status(&keyring)?.authority_keys_to_rewrap, 1);
    while store.rewrap_keyring(&root)? > 0 {}
    assert_eq!(store.keyring_status(&keyring)?.authority_keys_to_rewrap, 0);
    store.issue_ca_certificate(
        &keyring,
        Scope::Project(project),
        "internal",
        &names(&["api.internal.acme.example"]),
        NOW,
    )?;

    store.remove_ca("internal")?;
    assert_eq!(
        records::count(&store.connection, "SELECT COUNT(*) FROM authority_keys", [])?,
        0
    );
    Ok(())
}

#[test]
fn test_an_ssh_authority_signs_allowed_principals_and_host_names() -> Result {
    let (mut store, keyring, project) = testing::keyed_project()?;
    let authority = store.create_ca(
        &keyring,
        Valid::create(AuthoritySpec {
            name: "ops".parse()?,
            kind: Kind::Ssh,
            domains: vec!["internal.acme.example".to_owned()],
            principals: vec!["alice".to_owned()],
            default_lifetime_ms: None,
            max_lifetime_ms: None,
        })?,
        NOW,
    )?;
    assert!(authority.root()?.certificate.starts_with("ssh-ed25519 "));
    let public_key = ssh::generate_root("alice@laptop")?.public_key;
    let request = |principals: &[&str]| SignRequest {
        public_key: public_key.clone(),
        principals: principals.iter().map(|name| (*name).to_owned()).collect(),
        lifetime_seconds: None,
    };
    let signed = store.sign_ca_ssh_certificate(
        &keyring,
        Scope::Project(project),
        "ops",
        CertificateKind::User,
        &request(&["alice"]),
        NOW,
    )?;
    assert!(
        signed
            .certificate
            .starts_with("ssh-ed25519-cert-v01@openssh.com ")
    );
    assert_eq!(signed.expires_at_ms, NOW.after(8 * HOUR_MS).as_ms());
    let sign = |kind, principals: &[&str]| {
        store
            .sign_ca_ssh_certificate(
                &keyring,
                Scope::Project(project),
                "ops",
                kind,
                &request(principals),
                NOW,
            )
            .map_err(|error| error.category())
            .err()
    };
    assert_eq!(
        sign(CertificateKind::User, &["root"]),
        Some(Category::PermissionDenied)
    );
    assert_eq!(
        sign(CertificateKind::Host, &["db.internal.acme.example"]),
        None
    );
    assert_eq!(
        sign(CertificateKind::Host, &["db.other.example"]),
        Some(Category::PermissionDenied)
    );
    assert!(
        store
            .issue_ca_certificate(
                &keyring,
                Scope::Project(project),
                "ops",
                &names(&["db.internal.acme.example"]),
                NOW
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn test_grants_to_an_ssh_principal_resolve_and_leave_with_the_authority() -> Result {
    let (mut store, keyring, project) = testing::keyed_project()?;
    let authority = store.create_ca(
        &keyring,
        Valid::create(AuthoritySpec {
            name: "ops".parse()?,
            kind: Kind::Ssh,
            domains: Vec::new(),
            principals: vec!["alice".to_owned()],
            default_lifetime_ms: None,
            max_lifetime_ms: None,
        })?,
        NOW,
    )?;
    let target = |name: &str| SubjectTarget {
        kind: SubjectKind::Ssh,
        name: name.to_owned(),
    };
    let (subject, name) = store.resolve_subject(&target("ops/alice"))?;
    assert_eq!(
        subject,
        Subject::Ssh {
            authority: authority.id,
            principal: "alice".to_owned(),
        }
    );
    assert_eq!(name, "ops/alice");
    assert_eq!(subject.to_string(), format!("ssh/{}/alice", authority.id));
    create(&mut store, &keyring)?;
    let refused = |name: &str| {
        store
            .resolve_subject(&target(name))
            .map_err(|error| error.category())
            .err()
    };
    assert_eq!(refused("ops/root"), Some(Category::PermissionDenied));
    assert_eq!(refused("nobody/alice"), Some(Category::NotFound));
    assert_eq!(refused("internal/alice"), Some(Category::InvalidInput));

    store.grant(
        RequestId::new(),
        &Relationship {
            object: Object::project(project),
            project: Some(project),
            object_name: None,
            role: Name::built_in(MEMBER),
            subject: subject.clone(),
            subject_name: Some(name),
            created_at: NOW,
            created_by: Principal::Root,
            expires_at: None,
        },
    )?;
    assert_eq!(store.list_relationships_of(&subject, NOW)?.len(), 1);
    store.remove_ca("ops")?;
    assert_eq!(store.list_relationships_of(&subject, NOW)?, []);
    Ok(())
}
