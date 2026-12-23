use std::time::Duration;

use aws_lc_rs::signature::{
    ECDSA_P256_SHA256_FIXED, RSA_PKCS1_2048_8192_SHA256, RsaPublicKeyComponents, UnparsedPublicKey,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use capsid_core::units::{KIB, bytes_usize};
use capsid_protocol::time::UnixMillis;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Map, Value};

use crate::error::{Error, Result};

// A provider's clock and ours may differ by this much.
const CLOCK_MARGIN: Duration = Duration::from_secs(60);

const MAX_TOKEN_BYTES: usize = bytes_usize(16 * KIB);

const MAX_NAME_BYTES: usize = 256;

const MAX_GROUPS: usize = 256;

const EMAIL: &str = "email";

// An uncompressed P-256 point: the tag, then x and y.
const UNCOMPRESSED: u8 = 0x04;

const COORDINATE_BYTES: usize = 32;

// The provider's published keys.
// no-slop-allow: require-deny-unknown-fields -- the provider writes it, and may say more
#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct Jwks {
    pub(crate) keys: Vec<Jwk>,
}

// One published key; members of key types other than RSA and P-256 are
// ignored.
// no-slop-allow: require-deny-unknown-fields -- the provider writes it, and may say more
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct Jwk {
    pub(crate) kty: String,

    #[serde(default)]
    pub(crate) kid: Option<String>,

    #[serde(default)]
    pub(crate) crv: Option<String>,

    #[serde(default)]
    pub(crate) n: Option<String>,

    #[serde(default)]
    pub(crate) e: Option<String>,

    #[serde(default)]
    pub(crate) x: Option<String>,

    #[serde(default)]
    pub(crate) y: Option<String>,
}

impl Jwks {
    pub(crate) fn has(&self, kid: Option<&str>) -> bool {
        kid.is_none_or(|kid| self.keys.iter().any(|key| key.kid.as_deref() == Some(kid)))
    }
}

// no-slop-allow: require-deny-unknown-fields -- the provider writes it, and may say more
#[derive(Deserialize)]
struct Header {
    alg: String,

    #[serde(default)]
    kid: Option<String>,
}

// What an ID token must name: the provider that issued it and the client it
// was issued to.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Expected<'a> {
    pub(crate) issuer: &'a str,

    pub(crate) client_id: &'a str,
}

// The claims of a verified ID token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Claims(pub Map<String, Value>);

// The key ID an ID token's header names, if any, so a caller can fetch the
// provider's keys again when it doesn't know it.
pub(crate) fn key_id(token: &str) -> Result<Option<String>> {
    let (header, _, _) = parts(token)?;
    Ok(decode::<Header>(header)?.kid)
}

// The claims of an ID token that a key in `keys` signed with RS256 or ES256,
// that names `expected`, and that is live at `now`.
pub(crate) fn verify(
    token: &str,
    keys: &Jwks,
    expected: Expected<'_>,
    now: UnixMillis,
) -> Result<Claims> {
    let (header, body, signature) = parts(token)?;
    let decoded: Header = decode(header)?;
    let signature = URL_SAFE_NO_PAD.decode(signature).map_err(|error| {
        Error::unauthenticated("the ID token's signature is not base64url").with_source(error)
    })?;
    let signed = &token.as_bytes()[..header.len() + 1 + body.len()];
    let kty = match decoded.alg.as_str() {
        "RS256" => "RSA",
        "ES256" => "EC",
        other => {
            return Err(Error::unauthenticated(format!(
                "the ID token is signed with {other}; only RS256 and ES256 are accepted"
            )));
        }
    };
    let key = key(keys, decoded.kid.as_deref(), kty)?;
    let verified = match kty {
        "RSA" => {
            let components = RsaPublicKeyComponents {
                n: bytes(key.n.as_deref())?,
                e: bytes(key.e.as_deref())?,
            };
            components.verify(&RSA_PKCS1_2048_8192_SHA256, signed, &signature)
        }
        _ => {
            UnparsedPublicKey::new(&ECDSA_P256_SHA256_FIXED, point(key)?).verify(signed, &signature)
        }
    };
    verified.map_err(|error| {
        Error::unauthenticated("the ID token's signature does not verify").with_source(error)
    })?;

    let claims: Map<String, Value> = decode(body)?;
    check(&claims, expected, now)?;
    Ok(Claims(claims))
}

fn parts(token: &str) -> Result<(&str, &str, &str)> {
    if token.len() > MAX_TOKEN_BYTES {
        return Err(Error::unauthenticated("the ID token is too long"));
    }

    let mut parts = token.split('.');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(header), Some(body), Some(signature), None) => Ok((header, body, signature)),
        _ => Err(Error::unauthenticated("the ID token is not a compact JWS")),
    }
}

fn decode<T: DeserializeOwned>(part: &str) -> Result<T> {
    let bytes = URL_SAFE_NO_PAD.decode(part).map_err(|error| {
        Error::unauthenticated("the ID token is not base64url").with_source(error)
    })?;
    serde_json::from_slice(&bytes)
        .map_err(|error| Error::unauthenticated("the ID token is not JSON").with_source(error))
}

// The key that signed a token: the one its `kid` names, or the only key of
// the type when it names none.
fn key<'a>(keys: &'a Jwks, kid: Option<&str>, kty: &str) -> Result<&'a Jwk> {
    let mut candidates = keys
        .keys
        .iter()
        .filter(|key| key.kty == kty)
        .filter(|key| kid.is_none_or(|kid| key.kid.as_deref() == Some(kid)));
    match (candidates.next(), candidates.next()) {
        (Some(key), None) => Ok(key),
        (Some(_), Some(_)) => Err(Error::unauthenticated(
            "the ID token names no key, and several match",
        )),
        (None, _) => Err(Error::unauthenticated(
            "no key of the provider signed the ID token",
        )),
    }
}

fn bytes(value: Option<&str>) -> Result<Vec<u8>> {
    let value = value.ok_or_else(|| Error::unauthenticated("a provider key lacks a member"))?;
    URL_SAFE_NO_PAD.decode(value).map_err(|error| {
        Error::unauthenticated("a provider key is not base64url").with_source(error)
    })
}

fn point(key: &Jwk) -> Result<Vec<u8>> {
    if key.crv.as_deref() != Some("P-256") {
        return Err(Error::unauthenticated(
            "an EC key of the provider is not on P-256",
        ));
    }

    let (x, y) = (bytes(key.x.as_deref())?, bytes(key.y.as_deref())?);
    if x.len() != COORDINATE_BYTES || y.len() != COORDINATE_BYTES {
        return Err(Error::unauthenticated(
            "an EC key of the provider has a wrong length",
        ));
    }

    Ok([&[UNCOMPRESSED][..], &x, &y].concat())
}

fn check(claims: &Map<String, Value>, expected: Expected<'_>, now: UnixMillis) -> Result<()> {
    if claims.get("iss").and_then(Value::as_str) != Some(expected.issuer) {
        return Err(Error::unauthenticated("the ID token names another issuer"));
    }

    let audiences: Vec<&str> = match claims.get("aud") {
        Some(Value::String(audience)) => vec![audience],
        Some(Value::Array(audiences)) => audiences.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    };
    if !audiences.contains(&expected.client_id) {
        return Err(Error::unauthenticated(
            "the ID token was issued to another client",
        ));
    }

    let azp = claims.get("azp").and_then(Value::as_str);
    if (audiences.len() > 1 || azp.is_some()) && azp != Some(expected.client_id) {
        return Err(Error::unauthenticated(
            "the ID token was issued to another party",
        ));
    }

    let time = |name| {
        claims
            .get(name)
            .and_then(Value::as_u64)
            .map(UnixMillis::from_secs)
    };
    let expires_at =
        time("exp").ok_or_else(|| Error::unauthenticated("the ID token has no expiry"))?;
    if expires_at + CLOCK_MARGIN <= now {
        return Err(Error::unauthenticated("the ID token has expired"));
    }

    let issued =
        time("iat").ok_or_else(|| Error::unauthenticated("the ID token has no issue time"))?;
    if issued > now + CLOCK_MARGIN {
        return Err(Error::unauthenticated(
            "the ID token was issued in the future",
        ));
    }
    Ok(())
}

// How a provider's claims name a person and their groups, and which people
// it admits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mapping {
    pub name_claim: String,

    pub groups_claim: Option<String>,

    // Email domains a person's name must end in; any when empty.
    pub domains: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Person {
    pub name: String,

    pub groups: Vec<String>,
}

impl Claims {
    pub fn person(&self, mapping: &Mapping) -> Result<Person> {
        let claim = &mapping.name_claim;
        let name = self
            .0
            .get(claim)
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .ok_or_else(|| Error::unauthenticated(format!("the ID token has no {claim} claim")))?;
        if name.len() > MAX_NAME_BYTES {
            return Err(Error::unauthenticated(format!(
                "the ID token's {claim} is longer than {MAX_NAME_BYTES} bytes"
            )));
        }

        if claim == EMAIL && self.0.get("email_verified").and_then(Value::as_bool) != Some(true) {
            return Err(Error::unauthenticated(format!(
                "the provider has not verified the email {name}"
            )));
        }

        if !mapping.domains.is_empty()
            && !mapping.domains.iter().any(|domain| {
                name.rsplit_once('@')
                    .is_some_and(|(_, at)| at.eq_ignore_ascii_case(domain))
            })
        {
            return Err(Error::denied(format!(
                "{name} is not in a domain this provider admits"
            )));
        }

        let groups = match mapping
            .groups_claim
            .as_ref()
            .and_then(|claim| self.0.get(claim))
        {
            None => Vec::new(),
            Some(Value::Array(groups)) => {
                let groups: Vec<String> = groups
                    .iter()
                    .filter_map(Value::as_str)
                    .filter(|group| !group.is_empty() && group.len() <= MAX_NAME_BYTES)
                    .map(str::to_owned)
                    .collect();
                if groups.len() > MAX_GROUPS {
                    return Err(Error::unauthenticated(format!(
                        "the ID token names more than {MAX_GROUPS} groups"
                    )));
                }
                groups
            }
            Some(_) => {
                return Err(Error::unauthenticated(
                    "the ID token's groups claim is not a list",
                ));
            }
        };
        Ok(Person {
            name: name.to_owned(),
            groups,
        })
    }
}

#[cfg(test)]
mod tests;
