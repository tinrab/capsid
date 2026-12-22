mod error;

use aws_lc_rs::{
    aead::{AES_256_GCM, Aad, NONCE_LEN, Nonce, RandomizedNonceKey},
    encoding::AsDer,
    hmac,
    rand::{self, SystemRandom},
    signature::{
        ECDSA_P256_SHA256_ASN1, ECDSA_P256_SHA256_ASN1_SIGNING, ED25519, EcdsaKeyPair,
        Ed25519KeyPair, KeyPair, UnparsedPublicKey,
    },
};
use base64::{Engine, engine::general_purpose::STANDARD};
use capsid_model::{KmsKeyId, ProjectId, kms::KeyType};
use uuid::Uuid;
use zeroize::Zeroizing;

pub use error::{Error, Result};

// Ciphertexts and signatures read `capsid:v<version>:<base64>`.
const PREFIX: &str = "capsid:v";

// The bytes of an AES-256 key, a data key, and an HMAC key.
const SYMMETRIC_KEY_BYTES: usize = 32;

const PEM_LINE: usize = 64;

// What a ciphertext is bound to: it opens only under the key and version
// that made it, in its project, with the same context.
pub struct Scope<'a> {
    pub project: ProjectId,

    pub key: KmsKeyId,

    pub context: &'a [u8],
}

impl Scope<'_> {
    fn associated(&self, version: u32) -> Vec<u8> {
        let mut data =
            Vec::with_capacity(2 * size_of::<Uuid>() + size_of::<u32>() + self.context.len());
        data.extend_from_slice(self.project.as_uuid().as_bytes());
        data.extend_from_slice(self.key.as_uuid().as_bytes());
        data.extend_from_slice(&version.to_be_bytes());
        data.extend_from_slice(self.context);
        data
    }
}

// New key material of `key_type`: the raw key of a symmetric one, the
// PKCS#8 document of an asymmetric one.
pub fn generate(key_type: KeyType) -> Result<Zeroizing<Vec<u8>>> {
    Ok(Zeroizing::new(match key_type {
        KeyType::Aes256Gcm | KeyType::HmacSha256 => random(SYMMETRIC_KEY_BYTES)?.to_vec(),
        KeyType::EcdsaP256 => {
            EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &SystemRandom::new())?
                .as_ref()
                .to_vec()
        }
        KeyType::Ed25519 => Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())?
            .as_ref()
            .to_vec(),
    }))
}

// A new 256-bit data key.
pub fn data_key() -> Result<Zeroizing<Vec<u8>>> {
    random(SYMMETRIC_KEY_BYTES)
}

fn random(bytes: usize) -> Result<Zeroizing<Vec<u8>>> {
    let mut key = Zeroizing::new(vec![0; bytes]);
    rand::fill(&mut key)?;
    Ok(key)
}

// The version a ciphertext or signature names.
pub fn version(sealed: &str) -> Result<u32> {
    split(sealed).map(|(version, _)| version)
}

fn split(sealed: &str) -> Result<(u32, &str)> {
    sealed
        .strip_prefix(PREFIX)
        .and_then(|rest| rest.split_once(':'))
        // Digits only, with no leading zero, so each version has one text.
        .filter(|(version, _)| {
            !version.starts_with('0') && version.bytes().all(|byte| byte.is_ascii_digit())
        })
        .and_then(|(version, body)| Some((version.parse().ok()?, body)))
        .ok_or_else(|| Error::invalid("not a KMS ciphertext or signature: it starts capsid:v<N>:"))
}

fn join(version: u32, body: &[u8]) -> String {
    format!("{PREFIX}{version}:{}", STANDARD.encode(body))
}

fn body(sealed: &str) -> Result<(u32, Vec<u8>)> {
    let (version, body) = split(sealed)?;
    let bytes = STANDARD
        .decode(body)
        .map_err(|error| Error::invalid("the KMS data isn't base64").with_source(error))?;
    Ok((version, bytes))
}

pub fn encrypt(
    material: &[u8],
    version: u32,
    scope: &Scope<'_>,
    plaintext: &[u8],
) -> Result<String> {
    let key = RandomizedNonceKey::new(&AES_256_GCM, material)?;
    let mut sealed = plaintext.to_vec();
    let nonce = key.seal_in_place_append_tag(Aad::from(scope.associated(version)), &mut sealed)?;
    let mut body = nonce.as_ref().to_vec();
    body.append(&mut sealed);
    Ok(join(version, &body))
}

// Opens a ciphertext with the material of the version it names.
pub fn decrypt(material: &[u8], scope: &Scope<'_>, ciphertext: &str) -> Result<Zeroizing<Vec<u8>>> {
    let (version, body) = body(ciphertext)?;
    let refused = || Error::invalid("the ciphertext doesn't open under this key and context");
    if body.len() < NONCE_LEN {
        return Err(refused());
    }

    let (nonce, sealed) = body.split_at(NONCE_LEN);
    let nonce =
        Nonce::try_assume_unique_for_key(nonce).map_err(|error| refused().with_source(error))?;
    let key = RandomizedNonceKey::new(&AES_256_GCM, material)?;
    let mut opened = Zeroizing::new(sealed.to_vec());
    let length = key
        .open_in_place(nonce, Aad::from(scope.associated(version)), &mut opened)
        .map_err(|error| refused().with_source(error))?
        .len();
    opened.truncate(length);
    Ok(opened)
}

pub fn sign(key_type: KeyType, material: &[u8], version: u32, message: &[u8]) -> Result<String> {
    let signature = match key_type {
        KeyType::EcdsaP256 => EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, material)?
            .sign(&SystemRandom::new(), message)?
            .as_ref()
            .to_vec(),
        KeyType::Ed25519 => Ed25519KeyPair::from_pkcs8(material)?
            .sign(message)
            .as_ref()
            .to_vec(),
        KeyType::HmacSha256 => hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, material), message)
            .as_ref()
            .to_vec(),
        KeyType::Aes256Gcm => return Err(Error::invalid("an aes256-gcm key doesn't sign")),
    };
    Ok(join(version, &signature))
}

// Whether `signature` is the material's signature of `message`; the caller
// picks the material by the signature's version.
pub fn verify(key_type: KeyType, material: &[u8], signature: &str, message: &[u8]) -> Result<bool> {
    let (_, signature) = body(signature)?;
    Ok(match key_type {
        KeyType::EcdsaP256 => {
            let pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, material)?;
            UnparsedPublicKey::new(&ECDSA_P256_SHA256_ASN1, pair.public_key().as_ref())
                .verify(message, &signature)
                .is_ok()
        }
        KeyType::Ed25519 => {
            let pair = Ed25519KeyPair::from_pkcs8(material)?;
            UnparsedPublicKey::new(&ED25519, pair.public_key().as_ref())
                .verify(message, &signature)
                .is_ok()
        }
        KeyType::HmacSha256 => hmac::verify(
            &hmac::Key::new(hmac::HMAC_SHA256, material),
            message,
            &signature,
        )
        .is_ok(),
        KeyType::Aes256Gcm => return Err(Error::invalid("an aes256-gcm key doesn't verify")),
    })
}

// The public key of an asymmetric key, as SubjectPublicKeyInfo in PEM.
pub fn public_key(key_type: KeyType, material: &[u8]) -> Result<String> {
    let der = match key_type {
        KeyType::EcdsaP256 => EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, material)?
            .public_key()
            .as_der()?
            .as_ref()
            .to_vec(),
        KeyType::Ed25519 => Ed25519KeyPair::from_pkcs8(material)?
            .public_key()
            .as_der()?
            .as_ref()
            .to_vec(),
        KeyType::Aes256Gcm | KeyType::HmacSha256 => {
            return Err(Error::invalid(format!(
                "a {key_type} key has no public key"
            )));
        }
    };
    let encoded = STANDARD.encode(der);
    let mut pem = String::from("-----BEGIN PUBLIC KEY-----\n");
    for line in encoded.as_bytes().chunks(PEM_LINE) {
        pem.push_str(&String::from_utf8_lossy(line));
        pem.push('\n');
    }

    pem.push_str("-----END PUBLIC KEY-----\n");
    Ok(pem)
}

#[cfg(test)]
mod tests;
