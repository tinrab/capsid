use aws_lc_rs::{
    rand::SystemRandom,
    signature::{
        ECDSA_P256_SHA256_ASN1, ECDSA_P256_SHA256_ASN1_SIGNING, EcdsaKeyPair, UnparsedPublicKey,
    },
};

use crate::{
    error::{Error, Result},
    inspection::public_key,
    pem::key,
};

const CONTEXT: &[u8] = b"capsid-member-proof-v1\0";

// What a member proves with its key. One proof never stands for another.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Purpose {
    LateRenewal,

    Attachment,

    DurableSeat,

    Blob,
}

impl Purpose {
    fn context(self) -> &'static [u8] {
        match self {
            Self::LateRenewal => b"late-renewal\0",
            Self::Attachment => b"attachment\0",
            Self::DurableSeat => b"durable-seat\0",
            Self::Blob => b"blob\0",
        }
    }
}

fn signed(purpose: Purpose, message: &[u8]) -> Vec<u8> {
    [CONTEXT, purpose.context(), message].concat()
}

// Signs `message` with the key of a member's certificate.
pub fn prove(purpose: Purpose, private_key: &str, message: &[u8]) -> Result<Vec<u8>> {
    let key = key(private_key)?;
    let pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, key.secret_der())?;
    let signature = pair.sign(&SystemRandom::new(), &signed(purpose, message))?;
    Ok(signature.as_ref().to_vec())
}

// Whether the holder of the certificate `der` signed `message`. Who signed the
// certificate is for the caller to check.
pub fn check_proof(purpose: Purpose, der: &[u8], message: &[u8], signature: &[u8]) -> Result<()> {
    UnparsedPublicKey::new(&ECDSA_P256_SHA256_ASN1, public_key(der)?)
        .verify(&signed(purpose, message), signature)
        .map_err(|error| {
            Error::denied("the signature is not of the certificate's key").with_source(error)
        })
}
