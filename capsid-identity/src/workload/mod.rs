use aws_lc_rs::{
    rand::SystemRandom,
    signature::{
        ECDSA_P256_SHA256_FIXED, ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair as _,
        UnparsedPublicKey,
    },
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use capsid_model::{
    edge::passes::PassClaims,
    identity::{ALGORITHM, Claims, Jwk, Jwks},
    time::UnixMillis,
};
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    Issuer, KeyPair, KeyUsagePurpose, PKCS_ECDSA_P256_SHA256, SanType,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use zeroize::Zeroizing;

use crate::{
    authority::{CLOCK_SKEW, certificate_time, unix_millis},
    error::{Error, Result},
};

// An uncompressed P-256 point: the tag, then x and y.
const POINT_BYTES: usize = 65;

const UNCOMPRESSED: u8 = 0x04;

const COORDINATE_BYTES: usize = 32;

const AUTHORITY_TTL: time::Duration = time::Duration::days(365);

// Verifiers accept a token this far past its expiry or before its start.
const TOKEN_LEEWAY_SECONDS: u64 = 60;

const MAX_TOKEN_BYTES: usize = 8 * 1024;

const TOKEN_TYPE: &str = "JWT";

// The same key signs both, and a sandbox picks the audience of its tokens, so
// only the type keeps a token from passing for a person's pass.
const PASS_TYPE: &str = "capsid-pass+jwt";

#[derive(Serialize, Deserialize)]
struct Header {
    alg: String,

    typ: String,

    kid: String,
}

// A new private key, with what is published about it: the public point of
// a token key, or the certificate of a workload CA.
pub struct NewKey {
    pub private: Zeroizing<Vec<u8>>,

    pub public: Vec<u8>,
}

// A P-256 key that signs tokens; `private` is PKCS#8 DER.
pub fn generate_token_key() -> Result<NewKey> {
    let document =
        EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &SystemRandom::new())
            .map_err(|_| Error::internal("token key generation failed"))?;
    let private = Zeroizing::new(document.as_ref().to_vec());
    let public = token_key(&private)?.public_key().as_ref().to_vec();
    Ok(NewKey { private, public })
}

fn token_key(private: &[u8]) -> Result<EcdsaKeyPair> {
    EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, private)
        .map_err(|_| Error::internal("invalid token signing key"))
}

pub fn jwk(kid: &str, public: &[u8]) -> Result<Jwk> {
    if public.len() != POINT_BYTES || public[0] != UNCOMPRESSED {
        return Err(Error::internal("invalid token public key"));
    }

    Ok(Jwk {
        kty: "EC".to_owned(),
        crv: "P-256".to_owned(),
        x: URL_SAFE_NO_PAD.encode(&public[1..=COORDINATE_BYTES]),
        y: URL_SAFE_NO_PAD.encode(&public[1 + COORDINATE_BYTES..]),
        kid: kid.to_owned(),
        alg: ALGORITHM.to_owned(),
        usage: "sig".to_owned(),
    })
}

fn point(jwk: &Jwk) -> Option<Vec<u8>> {
    if jwk.kty != "EC" || jwk.crv != "P-256" || jwk.alg != ALGORITHM {
        return None;
    }

    let x = URL_SAFE_NO_PAD.decode(&jwk.x).ok()?;
    let y = URL_SAFE_NO_PAD.decode(&jwk.y).ok()?;
    if x.len() != COORDINATE_BYTES || y.len() != COORDINATE_BYTES {
        return None;
    }

    let mut point = Vec::with_capacity(POINT_BYTES);
    point.push(UNCOMPRESSED);
    point.extend_from_slice(&x);
    point.extend_from_slice(&y);
    Some(point)
}

pub fn sign_token(private: &[u8], kid: &str, claims: &Claims) -> Result<String> {
    sign(private, kid, TOKEN_TYPE, claims)
}

// Lets a browser through the routes for people on one host.
pub fn sign_pass(private: &[u8], kid: &str, claims: &PassClaims) -> Result<String> {
    sign(private, kid, PASS_TYPE, claims)
}

// A compact JWS (RFC 7515) over `claims`, signed with ES256.
fn sign(private: &[u8], kid: &str, typ: &str, claims: &impl Serialize) -> Result<String> {
    let header = Header {
        alg: ALGORITHM.to_owned(),
        typ: typ.to_owned(),
        kid: kid.to_owned(),
    };
    let mut token = encode_json(&header)?;
    token.push('.');
    token.push_str(&encode_json(claims)?);
    let signature = token_key(private)?
        .sign(&SystemRandom::new(), token.as_bytes())
        .map_err(|_| Error::internal("token signing failed"))?;
    token.push('.');
    token.push_str(&URL_SAFE_NO_PAD.encode(signature.as_ref()));
    Ok(token)
}

fn encode_json(value: &impl Serialize) -> Result<String> {
    Ok(URL_SAFE_NO_PAD.encode(serde_json::to_vec(value)?))
}

fn decode_json<T: DeserializeOwned>(part: &str) -> Result<T> {
    let bytes = URL_SAFE_NO_PAD
        .decode(part)
        .map_err(|_| Error::denied("the token is not a compact JWS"))?;
    serde_json::from_slice(&bytes).map_err(|_| Error::denied("the token is not a Capsid identity"))
}

// What a token must say besides its signature.
#[derive(Debug, Clone, Default)]
pub struct Expected<'a> {
    pub issuer: Option<&'a str>,

    pub audience: Option<&'a str>,
}

// The claims of a JWS of type `typ` that a key in `keys` signed.
fn verify<T: DeserializeOwned>(token: &str, keys: &Jwks, typ: &str) -> Result<T> {
    if token.len() > MAX_TOKEN_BYTES {
        return Err(Error::denied("the token is too long"));
    }

    let mut parts = token.splitn(3, '.');
    let (Some(header), Some(body), Some(signature)) = (parts.next(), parts.next(), parts.next())
    else {
        return Err(Error::denied("the token is not a compact JWS"));
    };
    let decoded: Header = decode_json(header)?;
    if decoded.alg != ALGORITHM {
        return Err(Error::denied("the token is not signed with ES256"));
    }

    if decoded.typ != typ {
        return Err(Error::denied("the token is of another type"));
    }

    let point = keys
        .keys
        .iter()
        .find(|key| key.kid == decoded.kid)
        .and_then(point)
        .ok_or_else(|| Error::denied("no published key signed the token"))?;
    let signature = URL_SAFE_NO_PAD
        .decode(signature)
        .map_err(|_| Error::denied("the token signature is not base64url"))?;
    let signed = &token[..header.len() + 1 + body.len()];
    UnparsedPublicKey::new(&ECDSA_P256_SHA256_FIXED, point)
        .verify(signed.as_bytes(), &signature)
        .map_err(|_| Error::denied("the token signature does not verify"))?;
    decode_json(body)
}

// The claims of a pass that is live at `now`.
pub fn verify_pass(pass: &str, keys: &Jwks, now: UnixMillis) -> Result<PassClaims> {
    let claims: PassClaims = verify(pass, keys, PASS_TYPE)?;
    if claims.exp <= now.as_secs() {
        return Err(Error::denied("the pass has expired"));
    }
    Ok(claims)
}

// The claims of a token that a key in `keys` signed, that is live at `now`,
// and that names what `expected` asks for.
pub fn verify_token(
    token: &str,
    keys: &Jwks,
    expected: &Expected<'_>,
    now: UnixMillis,
) -> Result<Claims> {
    let claims: Claims = verify(token.trim(), keys, TOKEN_TYPE)?;
    let now = now.as_secs();
    if claims.exp + TOKEN_LEEWAY_SECONDS <= now {
        return Err(Error::denied("the token has expired"));
    }

    if claims.nbf > now + TOKEN_LEEWAY_SECONDS {
        return Err(Error::denied("the token is not valid yet"));
    }

    if expected.issuer.is_some_and(|issuer| issuer != claims.iss) {
        return Err(Error::denied("the token names another issuer"));
    }

    if expected
        .audience
        .is_some_and(|audience| audience != claims.aud)
    {
        return Err(Error::denied("the token names another audience"));
    }
    Ok(claims)
}

// A CA for workload certificates; `public` is its certificate in PEM. It
// names no trust domain, so changing the domain keeps it.
pub fn generate_authority(now: UnixMillis) -> Result<NewKey> {
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    let mut name = DistinguishedName::new();
    name.push(DnType::CommonName, "Capsid workload CA");
    params.distinguished_name = name;
    let start = certificate_time(now)?;
    params.not_before = start - CLOCK_SKEW;
    params.not_after = start + AUTHORITY_TTL;
    let certificate = params.self_signed(&key)?;
    Ok(NewKey {
        private: Zeroizing::new(key.serialize_der()),
        public: certificate.pem().into_bytes(),
    })
}

// A certificate for client and server TLS, with its key.
pub struct WorkloadCertificate {
    pub certificate: String,

    pub key: Zeroizing<String>,

    pub expires_at: UnixMillis,
}

// A certificate naming `spiffe_id`, signed by the workload CA whose
// certificate is `authority` and whose key is `private`.
pub fn issue_certificate(
    authority: &str,
    private: &[u8],
    spiffe_id: &str,
    now: UnixMillis,
    lifetime_seconds: u32,
) -> Result<WorkloadCertificate> {
    let issuer = Issuer::from_ca_cert_pem(authority, KeyPair::try_from(private)?)?;
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    let mut params = CertificateParams::default();
    params.subject_alt_names = vec![SanType::URI(spiffe_id.try_into()?)];
    params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    let start = certificate_time(now)?;
    params.not_before = start - CLOCK_SKEW;
    params.not_after = start + time::Duration::seconds(i64::from(lifetime_seconds));
    let expires_at = unix_millis(params.not_after)?;
    let certificate = params.signed_by(&key, &issuer)?;
    Ok(WorkloadCertificate {
        certificate: certificate.pem(),
        key: Zeroizing::new(key.serialize_pem()),
        expires_at,
    })
}

#[cfg(test)]
mod tests;
