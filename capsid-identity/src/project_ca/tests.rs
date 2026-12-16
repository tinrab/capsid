use std::sync::Arc;

use capsid_core::{testing::Result, units::HOUR_MS};
use rcgen::{CertificateParams, KeyPair, PKCS_ECDSA_P256_SHA256, PublicKeyData as _};
use rustls::{
    RootCertStore,
    client::{WebPkiServerVerifier, danger::ServerCertVerifier},
    crypto::aws_lc_rs,
    pki_types::{ServerName, UnixTime},
};
use x509_parser::prelude::{FromDer, X509Certificate};

use super::*;
use crate::pem::certificates;

fn domains() -> Vec<String> {
    vec!["internal.acme.example".to_owned()]
}

fn spec(names: &[String]) -> LeafSpec<'_> {
    LeafSpec {
        names,
        lifetime_ms: HOUR_MS,
        now: UnixMillis::now(),
    }
}

fn verifier(roots: &[&str]) -> Result<Arc<WebPkiServerVerifier>> {
    let mut store = RootCertStore::empty();
    for root in roots {
        store.add(certificates(root)?[0].clone())?;
    }
    Ok(WebPkiServerVerifier::builder_with_provider(
        Arc::new(store),
        Arc::new(aws_lc_rs::default_provider()),
    )
    .build()?)
}

fn verifies(verifier: &WebPkiServerVerifier, leaf: &str, name: &str) -> Result<bool> {
    let name = ServerName::try_from(name.to_owned())?;
    Ok(verifier
        .verify_server_cert(&certificates(leaf)?[0], &[], &name, &[], UnixTime::now())
        .is_ok())
}

#[test]
fn test_a_leaf_verifies_under_its_root_for_its_names_only() -> Result {
    let root = generate_root("internal", &domains(), UnixMillis::now())?;
    let names = vec![
        "api.internal.acme.example".to_owned(),
        "*.db.internal.acme.example".to_owned(),
    ];
    let leaf = issue(&root.certificate, &root.key, &spec(&names))?;
    assert!(leaf.key.is_some());
    let verifier = verifier(&[&root.certificate])?;
    assert!(verifies(
        &verifier,
        &leaf.certificate,
        "api.internal.acme.example"
    )?);
    assert!(verifies(
        &verifier,
        &leaf.certificate,
        "main.db.internal.acme.example"
    )?);
    assert!(!verifies(
        &verifier,
        &leaf.certificate,
        "web.internal.acme.example"
    )?);

    let other = generate_root("other", &domains(), UnixMillis::now())?;
    assert!(!verifies(
        &verifier,
        &issue(&other.certificate, &other.key, &spec(&names))?.certificate,
        "api.internal.acme.example"
    )?);
    Ok(())
}

#[test]
fn test_the_name_constraints_refuse_a_leaf_outside_the_domains() -> Result {
    let root = generate_root("internal", &domains(), UnixMillis::now())?;
    let outside = vec!["bank.example".to_owned()];
    let forged = issue(&root.certificate, &root.key, &spec(&outside))?;
    let verifier = verifier(&[&root.certificate])?;
    assert!(!verifies(&verifier, &forged.certificate, "bank.example")?);
    Ok(())
}

#[test]
fn test_a_request_keeps_its_key_and_gets_only_the_given_names() -> Result {
    let root = generate_root("internal", &domains(), UnixMillis::now())?;
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    let csr = CertificateParams::new(vec![
        "api.internal.acme.example".to_owned(),
        "extra.internal.acme.example".to_owned(),
    ])?
    .serialize_request(&key)?
    .pem()?;
    assert_eq!(
        requested_names(&csr)?,
        ["api.internal.acme.example", "extra.internal.acme.example"]
    );

    let names = vec!["api.internal.acme.example".to_owned()];
    let leaf = sign_request(&root.certificate, &root.key, &csr, &spec(&names))?;
    assert!(leaf.key.is_none());
    let der = certificates(&leaf.certificate)?;
    let (_, parsed) = X509Certificate::from_der(&der[0])?;
    assert_eq!(parsed.public_key().raw, key.subject_public_key_info());
    let verifier = verifier(&[&root.certificate])?;
    assert!(verifies(
        &verifier,
        &leaf.certificate,
        "api.internal.acme.example"
    )?);
    assert!(!verifies(
        &verifier,
        &leaf.certificate,
        "extra.internal.acme.example"
    )?);
    Ok(())
}

#[test]
fn test_a_bundle_of_two_roots_verifies_leaves_of_both() -> Result {
    let old = generate_root("internal", &domains(), UnixMillis::now())?;
    let new = generate_root("internal", &domains(), UnixMillis::now())?;
    let names = vec!["api.internal.acme.example".to_owned()];
    let verifier = verifier(&[&new.certificate, &old.certificate])?;
    for root in [&old, &new] {
        let leaf = issue(&root.certificate, &root.key, &spec(&names))?;
        assert!(verifies(
            &verifier,
            &leaf.certificate,
            "api.internal.acme.example"
        )?);
    }
    Ok(())
}
