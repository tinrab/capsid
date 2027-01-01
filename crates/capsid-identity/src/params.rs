use std::time::Duration;

use capsid_model::time::UnixMillis;
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    Issuer, KeyPair, KeyUsagePurpose, SanType,
};
use time::OffsetDateTime;

use crate::{
    conversion::{to_i64, to_u64},
    error::Result,
};

// Certificates start a little in the past, so a peer whose clock runs behind
// still accepts a certificate issued now.
pub(crate) const CLOCK_MARGIN: Duration = Duration::from_mins(5);

// Some programs refuse a certificate with a longer one.
const MAX_COMMON_NAME_BYTES: usize = 64;

// A CA that signs leaves only.
pub(crate) fn authority(name: &str, now: UnixMillis, ttl: Duration) -> Result<CertificateParams> {
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    params.distinguished_name = subject(Some(name));
    params.not_before = certificate_time(now - CLOCK_MARGIN)?;
    params.not_after = certificate_time(now + ttl)?;
    Ok(params)
}

// A leaf known by its `names`; `subject_name` repeats one of them, or what it is,
// for programs that show certificates.
pub(crate) fn leaf(
    subject_name: Option<&str>,
    names: Vec<SanType>,
    usages: Vec<ExtendedKeyUsagePurpose>,
    now: UnixMillis,
    ttl: Duration,
) -> Result<CertificateParams> {
    let mut params = CertificateParams::default();
    params.distinguished_name =
        subject(subject_name.filter(|name| name.len() <= MAX_COMMON_NAME_BYTES));
    params.subject_alt_names = names;
    params.use_authority_key_identifier_extension = true;
    params.extended_key_usages = usages;
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params.not_before = certificate_time(now - CLOCK_MARGIN)?;
    params.not_after = certificate_time(now + ttl)?;
    Ok(params)
}

fn subject(name: Option<&str>) -> DistinguishedName {
    let mut subject = DistinguishedName::new();
    if let Some(name) = name {
        subject.push(DnType::CommonName, name);
    }
    subject
}

// The CA whose certificate is in PEM and whose key is in PKCS#8 DER.
pub(crate) fn issuer(certificate: &str, key: &[u8]) -> Result<Issuer<'static, KeyPair>> {
    Ok(Issuer::from_ca_cert_pem(
        certificate,
        KeyPair::try_from(key)?,
    )?)
}

// X.509 validity has whole-second precision; a caller that records a
// certificate's expiry next to it records this truncated time.
pub fn whole_seconds(at: UnixMillis) -> UnixMillis {
    UnixMillis::from_secs(at.as_secs())
}

pub(crate) fn certificate_time(at: UnixMillis) -> Result<OffsetDateTime> {
    let seconds = to_i64(at.as_secs(), "certificate time")?;
    Ok(OffsetDateTime::from_unix_timestamp(seconds)?)
}

pub(crate) fn unix_millis(at: OffsetDateTime) -> Result<UnixMillis> {
    Ok(UnixMillis::from_secs(to_u64(
        at.unix_timestamp(),
        "certificate time",
    )?))
}
