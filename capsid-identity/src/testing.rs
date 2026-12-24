use std::time::Duration;

use capsid_model::{NodeId, cluster::Role, time::UnixMillis};
use rcgen::{
    BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, KeyUsagePurpose,
    PKCS_ECDSA_P256_SHA256,
};
use zeroize::Zeroizing;

use crate::{
    CERT_TTL, Identity, Signatory, SigningRequest, bootstrap, error::Result,
    params::certificate_time, sign,
};

// Gives `signatory` a certificate as the controller of a new cluster.
pub fn certify(signatory: &Signatory, now: UnixMillis) -> Result<Identity> {
    let identity = bootstrap(NodeId::new(), None, now)?;
    let request = SigningRequest::generate()?;
    let certificate = sign(
        &identity,
        identity.node,
        Role::Controller,
        &request.csr,
        now,
        CERT_TTL,
    )?;
    signatory.install(certificate, request)?;
    Ok(identity)
}

// A chain for `names` that a throwaway CA signed, valid from `now` for `ttl`,
// and its key in PKCS#8.
pub fn chain(
    names: &[&str],
    now: UnixMillis,
    ttl: Duration,
) -> Result<(String, Zeroizing<Vec<u8>>)> {
    let authority = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign];
    let ca = params.self_signed(&authority)?;
    let issuer = Issuer::from_ca_cert_der(ca.der(), authority)?;
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    let mut params = CertificateParams::new(owned(names))?;
    params.use_authority_key_identifier_extension = true;
    params.not_before = certificate_time(now)?;
    params.not_after = certificate_time(now + ttl)?;
    let leaf = params.signed_by(&key, &issuer)?;
    Ok((
        format!("{}{}", leaf.pem(), ca.pem()),
        Zeroizing::new(key.serialize_der()),
    ))
}

// A PKCS#8 key in PEM.
pub fn key_pem(key: &[u8]) -> Result<String> {
    Ok(KeyPair::try_from(key)?.serialize_pem())
}

// A certificate signing request in PEM for `names`, with a new key.
pub fn signing_request(names: &[&str]) -> Result<String> {
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    Ok(CertificateParams::new(owned(names))?
        .serialize_request(&key)?
        .pem()?)
}

fn owned(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}
