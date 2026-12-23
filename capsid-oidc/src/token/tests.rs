use std::fmt::Debug;

use aws_lc_rs::{
    rand::SystemRandom,
    rsa::KeySize,
    signature::{
        ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair as _, RSA_PKCS1_SHA256, RsaKeyPair,
    },
};
use capsid_core::{Category, testing::Result};
use serde_json::json;

use super::*;

const ISSUER: &str = "https://login.example";

const CLIENT: &str = "capsid";

const NOW: UnixMillis = UnixMillis::from_secs(1_700_000_000);

const EXPECTED: Expected<'static> = Expected {
    issuer: ISSUER,
    client_id: CLIENT,
};

enum Signer {
    Rsa(RsaKeyPair),
    Ec(EcdsaKeyPair),
}

impl Signer {
    fn rsa() -> Result<Self> {
        Ok(Self::Rsa(RsaKeyPair::generate(KeySize::Rsa2048)?))
    }

    fn ec() -> Result<Self> {
        Ok(Self::Ec(EcdsaKeyPair::generate(
            &ECDSA_P256_SHA256_FIXED_SIGNING,
        )?))
    }

    fn jwk(&self, kid: &str) -> Jwk {
        let encode = |bytes: &[u8]| Some(URL_SAFE_NO_PAD.encode(bytes));
        match self {
            Self::Rsa(pair) => Jwk {
                kty: "RSA".to_owned(),
                kid: Some(kid.to_owned()),
                crv: None,
                n: encode(
                    pair.public_key()
                        .modulus()
                        .big_endian_without_leading_zero(),
                ),
                e: encode(
                    pair.public_key()
                        .exponent()
                        .big_endian_without_leading_zero(),
                ),
                x: None,
                y: None,
            },
            Self::Ec(pair) => {
                let point = pair.public_key().as_ref();
                Jwk {
                    kty: "EC".to_owned(),
                    kid: Some(kid.to_owned()),
                    crv: Some("P-256".to_owned()),
                    n: None,
                    e: None,
                    x: encode(&point[1..33]),
                    y: encode(&point[33..]),
                }
            }
        }
    }

    fn sign(&self, kid: &str, claims: &Value) -> Result<String> {
        let alg = match self {
            Self::Rsa(_) => "RS256",
            Self::Ec(_) => "ES256",
        };
        let header = json!({"alg": alg, "kid": kid, "typ": "JWT"});
        let signed = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&header)?),
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims)?)
        );
        let rng = SystemRandom::new();
        let signature = match self {
            Self::Rsa(pair) => {
                let mut signature = vec![0; pair.public_modulus_len()];
                pair.sign(&RSA_PKCS1_SHA256, &rng, signed.as_bytes(), &mut signature)?;
                signature
            }
            Self::Ec(pair) => pair.sign(&rng, signed.as_bytes())?.as_ref().to_vec(),
        };
        Ok(format!("{signed}.{}", URL_SAFE_NO_PAD.encode(signature)))
    }
}

fn claims() -> Value {
    json!({
        "iss": ISSUER,
        "aud": CLIENT,
        "sub": "00u1",
        "email": "alice@acme.example",
        "email_verified": true,
        "groups": ["platform", "oncall"],
        "iat": NOW.as_secs() - 10,
        "exp": NOW.as_secs() + 3600,
    })
}

fn category<T: Debug>(result: Result<T, Error>) -> Category {
    match result {
        Ok(value) => panic!("verification should fail, and gave {value:?}"),
        Err(error) => error.category(),
    }
}

#[test]
fn test_rs256_and_es256_tokens_verify_against_the_published_keys() -> Result {
    for signer in [Signer::rsa()?, Signer::ec()?] {
        let keys = Jwks {
            keys: vec![signer.jwk("k1")],
        };
        let token = signer.sign("k1", &claims())?;
        assert_eq!(key_id(&token)?.as_deref(), Some("k1"));
        let verified = verify(&token, &keys, EXPECTED, NOW)?;
        assert_eq!(verified.0["email"], "alice@acme.example");

        let other = Signer::ec()?.sign("k1", &claims())?;
        assert_eq!(
            category(verify(&other, &keys, EXPECTED, NOW)),
            Category::Unauthenticated
        );
        let unknown = signer.sign("k2", &claims())?;
        assert_eq!(
            category(verify(&unknown, &keys, EXPECTED, NOW)),
            Category::Unauthenticated
        );
    }
    Ok(())
}

#[test]
fn test_a_token_must_name_the_issuer_the_client_and_a_live_window() -> Result {
    let signer = Signer::rsa()?;
    let keys = Jwks {
        keys: vec![signer.jwk("k1")],
    };
    let changed = |name: &str, value: Value| -> Result<String> {
        let mut claims = claims();
        claims[name] = value;
        signer.sign("k1", &claims)
    };
    for token in [
        changed("iss", json!("https://other.example"))?,
        changed("aud", json!("someone-else"))?,
        changed("aud", json!([CLIENT, "api"]))?,
        changed("azp", json!("someone-else"))?,
        changed("exp", json!(NOW.as_secs() - 61))?,
        changed("iat", json!(NOW.as_secs() + 61))?,
    ] {
        assert_eq!(
            category(verify(&token, &keys, EXPECTED, NOW)),
            Category::Unauthenticated
        );
    }
    let mut several = claims();
    several["aud"] = json!([CLIENT, "api"]);
    several["azp"] = json!(CLIENT);
    verify(&signer.sign("k1", &several)?, &keys, EXPECTED, NOW)?;
    verify(
        &changed("exp", json!(NOW.as_secs() - 30))?,
        &keys,
        EXPECTED,
        NOW,
    )?;

    let unsigned = format!(
        "{}.{}.",
        URL_SAFE_NO_PAD.encode(br#"{"alg":"none"}"#),
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims())?)
    );
    assert_eq!(
        category(verify(&unsigned, &keys, EXPECTED, NOW)),
        Category::Unauthenticated
    );
    Ok(())
}

#[test]
fn test_claims_name_a_person_and_their_groups() -> Result {
    let mapping = Mapping {
        name_claim: "email".to_owned(),
        groups_claim: Some("groups".to_owned()),
        domains: vec!["acme.example".to_owned()],
    };
    let person = |claims: Value| -> Result<Person, Error> {
        let Value::Object(claims) = claims else {
            unreachable!("the claims are an object");
        };
        Claims(claims).person(&mapping)
    };
    assert_eq!(
        person(claims())?,
        Person {
            name: "alice@acme.example".to_owned(),
            groups: vec!["platform".to_owned(), "oncall".to_owned()],
        }
    );

    let mut unverified = claims();
    unverified["email_verified"] = json!(false);
    assert_eq!(category(person(unverified)), Category::Unauthenticated);
    let mut outside = claims();
    outside["email"] = json!("mallory@elsewhere.example");
    assert_eq!(category(person(outside)), Category::PermissionDenied);
    let mut long = claims();
    long["email"] = json!(format!("{}@acme.example", "a".repeat(300)));
    assert_eq!(category(person(long)), Category::Unauthenticated);
    let mut flat = claims();
    flat["groups"] = json!("platform");
    assert_eq!(category(person(flat)), Category::Unauthenticated);

    let by_username = Mapping {
        name_claim: "preferred_username".to_owned(),
        groups_claim: None,
        domains: Vec::new(),
    };
    let mut entra = claims();
    entra["preferred_username"] = json!("alice@acme.example");
    entra
        .as_object_mut()
        .map(|claims| claims.remove("email_verified"));
    let Value::Object(entra) = entra else {
        unreachable!("the claims are an object");
    };
    assert_eq!(
        Claims(entra).person(&by_username)?.groups,
        Vec::<String>::new()
    );
    Ok(())
}
