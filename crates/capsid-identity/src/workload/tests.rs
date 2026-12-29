use std::{collections::BTreeSet, sync::Arc, time::Duration};

use capsid_core::testing::Result;
use capsid_model::{
    AttemptId, InstanceId, LinkId, PassId, ProjectId,
    access::Principal,
    edge::links::LinkKind,
    identity::{AttemptClaims, Claims, Jwks},
    time::UnixMillis,
};
use rustls::{crypto::aws_lc_rs, pki_types::UnixTime, server::WebPkiClientVerifier};

use super::*;
use crate::{
    inspection::{SubjectName, inspect},
    pem::certificates,
};

const NOW: UnixMillis = UnixMillis::from_secs(1_700_000_000);

fn claims() -> Claims {
    let attempt = AttemptClaims {
        project: ProjectId::new(),
        project_path: "acme/web".to_owned(),
        workload: Some("api".to_owned()),
        function: None,
        instance: InstanceId::new(),
        instance_name: "api-1".to_owned(),
        attempt: AttemptId::new(),
        node: None,
    };
    Claims {
        iss: "https://issuer.example".to_owned(),
        sub: attempt.spiffe_id("cluster.example"),
        aud: "sts.example".to_owned(),
        iat: NOW.as_secs(),
        nbf: NOW.as_secs(),
        exp: NOW.as_secs() + 600,
        jti: "token-1".to_owned(),
        capsid: attempt,
    }
}

fn published(kid: &str, key: &NewKey) -> Result<Jwks> {
    Ok(Jwks {
        keys: vec![jwk(kid, &key.public)?],
    })
}

#[test]
fn test_token_verifies_under_its_key() -> Result {
    let key = generate_token_key()?;
    let claims = claims();
    assert_eq!(
        claims.sub,
        "spiffe://cluster.example/project/acme/web/workload/api"
    );
    let token = sign_token(&key.private, "k1", &claims)?;
    let keys = published("k1", &key)?;
    let expected = Expected {
        issuer: Some("https://issuer.example"),
        audience: Some("sts.example"),
    };
    assert_eq!(verify_token(&token, &keys, &expected, NOW)?, claims);

    let wrong_audience = Expected {
        audience: Some("other"),
        ..expected.clone()
    };
    assert!(verify_token(&token, &keys, &wrong_audience, NOW).is_err());
    let later = NOW + Duration::from_secs(600 + TOKEN_LEEWAY_SECONDS);
    assert!(verify_token(&token, &keys, &expected, later).is_err());

    let other = generate_token_key()?;
    assert!(verify_token(&token, &published("k1", &other)?, &expected, NOW).is_err());
    assert!(verify_token(&token, &published("k2", &key)?, &expected, NOW).is_err());
    Ok(())
}

#[test]
fn test_token_fails_with_any_byte_changed() -> Result {
    let key = generate_token_key()?;
    let token = sign_token(&key.private, "k1", &claims())?;
    let keys = published("k1", &key)?;
    for index in 0..token.len() {
        let mut bytes = token.clone().into_bytes();
        bytes[index] = if bytes[index] == b'A' { b'B' } else { b'A' };
        let changed = String::from_utf8(bytes)?;
        if changed != token {
            assert!(
                verify_token(&changed, &keys, &Expected::default(), NOW).is_err(),
                "byte {index}"
            );
        }
    }
    Ok(())
}

#[test]
fn test_a_token_a_pass_and_a_link_are_not_each_other() -> Result {
    let key = generate_token_key()?;
    let keys = published("k1", &key)?;
    let claims = PassClaims {
        jti: PassId::new(),
        aud: "box.example".to_owned(),
        iat: NOW.as_secs(),
        exp: NOW.as_secs() + 60,
        project: ProjectId::new(),
        principal: Principal::Root,
    };
    let pass = sign_pass(&key.private, "k1", &claims)?;
    assert_eq!(verify_pass(&pass, &keys, NOW)?, claims);
    assert!(verify_pass(&pass, &keys, NOW + Duration::from_mins(1)).is_err());

    let claims = LinkClaims {
        jti: LinkId::new(),
        aud: claims.aud,
        iat: claims.iat,
        exp: claims.exp,
        project: claims.project,
        instance: InstanceId::new(),
        kind: LinkKind::View,
        embed: BTreeSet::new(),
    };
    let link = sign_link(&key.private, "k1", &claims)?;
    assert_eq!(verify_link(&link, &keys, NOW)?, claims);
    assert!(verify_link(&link, &keys, NOW + Duration::from_mins(1)).is_err());

    // Each is refused for its type, before its claims are read.
    let token = sign_token(&key.private, "k1", &self::claims())?;
    let as_token = |text| verify_token(text, &keys, &Expected::default(), NOW).err();
    let as_pass = |text| verify_pass(text, &keys, NOW).err();
    let as_link = |text| verify_link(text, &keys, NOW).err();
    for refused in [
        as_token(&pass),
        as_token(&link),
        as_pass(&token),
        as_pass(&link),
        as_link(&token),
        as_link(&pass),
    ] {
        let refused = refused.ok_or("the other type was accepted")?;
        assert!(refused.to_string().contains("another type"), "{refused}");
    }
    Ok(())
}

#[test]
fn test_workload_certificate_chains_to_its_authority() -> Result {
    let authority = generate_authority(NOW)?;
    let authority_pem = String::from_utf8(authority.public.clone())?;
    let now = UnixMillis::now();
    let id = claims().capsid.spiffe_id("cluster.example");
    let issued = issue_certificate(
        &authority_pem,
        &authority.private,
        &id,
        now,
        Duration::from_mins(10),
    )?;
    assert_eq!(
        issued.expires_at,
        UnixMillis::from_secs(now.as_secs() + 600)
    );
    let der = certificates(&issued.certificate)?;
    let parsed = inspect(der[0].as_ref())?;
    assert!(!parsed.is_ca);
    assert!(parsed.client_auth && parsed.server_auth);
    assert_eq!(parsed.names, [SubjectName::Uri(id)]);

    let mut roots = rustls::RootCertStore::empty();
    roots.add(certificates(&authority_pem)?[0].clone())?;
    let verifier = WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots),
        Arc::new(aws_lc_rs::default_provider()),
    )
    .build()?;
    verifier.verify_client_cert(&der[0], &[], UnixTime::now())?;

    let other = generate_authority(NOW)?;
    let foreign = issue_certificate(
        &String::from_utf8(other.public)?,
        &other.private,
        "spiffe://cluster.example/project/x/instance/y",
        now,
        Duration::from_mins(10),
    )?;
    assert!(
        verifier
            .verify_client_cert(
                &certificates(&foreign.certificate)?[0],
                &[],
                UnixTime::now()
            )
            .is_err()
    );
    Ok(())
}
