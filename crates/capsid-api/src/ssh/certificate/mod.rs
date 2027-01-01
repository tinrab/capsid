use capsid_error::{Error, Result};
use russh::keys::{Certificate, HashAlg, PublicKey};
use ssh_key::certificate::CertType;

// What a valid user certificate presents: the key that signed it, which
// names an authority, and the principals it certifies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Presented {
    // An OpenSSH public key line.
    pub signing_key: String,

    pub principals: Vec<String>,

    // A sign-in certificate's key ID names the session it was made for.
    pub key_id: String,
}

// Checks a certificate whose key the client proved it holds: a user
// certificate, signed by the key it names, inside its validity window at
// `now` (Unix seconds), with a principal. Which authority holds the signing
// key, and whether it is trusted, is the store's to say.
pub(crate) fn check(certificate: &Certificate, now: u64) -> Result<Presented> {
    if certificate.cert_type() != CertType::User {
        return Err(Error::unauthenticated(
            "only a user certificate signs in to the SSH gateway",
        ));
    }

    if certificate.valid_principals().is_empty() {
        return Err(Error::unauthenticated("the certificate names no principal"));
    }

    let signer = certificate.signature_key();
    certificate
        .validate_at(now, [&signer.fingerprint(HashAlg::Sha256)])
        .map_err(|error| {
            Error::unauthenticated("the certificate is not valid").with_source(error)
        })?;
    let signing_key = PublicKey::new(signer.clone(), "")
        .to_openssh()
        .map_err(|error| Error::internal("the signing key did not encode").with_source(error))?;
    Ok(Presented {
        signing_key,
        principals: certificate.valid_principals().to_vec(),
        key_id: certificate.key_id().to_owned(),
    })
}

#[cfg(test)]
mod tests;
