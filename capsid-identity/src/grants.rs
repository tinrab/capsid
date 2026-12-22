use std::{error::Error as StdError, fmt::Display, str::FromStr, time::Duration};

use capsid_model::{ClusterId, time::UnixMillis};

use crate::{
    error::{Error, Result},
    inspection::{SubjectName, inspect},
    names::{SPIFFE_PREFIX, grant_uri},
    pem::leaf,
};

// How far a grant certificate's validity may lead or trail a host's clock.
const GRANT_CLOCK_MARGIN: Duration = Duration::from_secs(30);

// A grant is live until it expires, and never for longer than the lifetime
// its issuer grants plus the clock margin it allows.
pub fn grant_live(expires_at: UnixMillis, now: UnixMillis, lifetime: Duration) -> bool {
    expires_at > now && expires_at <= now + lifetime + GRANT_CLOCK_MARGIN
}

// A short-lived client certificate whose single SAN URI names a cluster, a
// scope, and the fields that scope binds; the URI must round-trip exactly.
pub trait ScopedGrant: Sized {
    const SCOPE: &'static str;

    fn cluster(&self) -> ClusterId;

    fn fields(&self) -> Vec<&dyn Display>;

    fn from_fields(cluster: ClusterId, fields: &[&str]) -> Result<Self>;

    fn uri(&self) -> String {
        grant_uri(self.cluster(), Self::SCOPE, &self.fields())
    }

    fn read(der: &[u8]) -> Result<(Self, UnixMillis)> {
        let certificate = CertificateGrant::read(der)?;
        let (cluster, fields) = certificate.fields(Self::SCOPE)?;
        let grant = Self::from_fields(cluster, &fields)?;
        if grant.uri() != certificate.uri {
            return Err(Error::denied(format!("noncanonical {} grant", Self::SCOPE)));
        }
        Ok((grant, certificate.expires_at))
    }

    // Reads the grant from the leaf of a PEM certificate chain.
    fn read_leaf(pem: &str) -> Result<(Self, UnixMillis)> {
        Self::read(leaf(pem)?.as_ref())
    }
}

pub(crate) struct CertificateGrant {
    pub uri: String,

    pub expires_at: UnixMillis,
}

impl CertificateGrant {
    pub(crate) fn read(der: &[u8]) -> Result<Self> {
        let inspection = inspect(der)?;
        if inspection.names.is_empty() {
            return Err(Error::denied("grant certificate has no grant"));
        }

        let [SubjectName::Uri(uri)] = inspection.names.as_slice() else {
            return Err(Error::denied(
                "grant certificate needs exactly one scoped URI",
            ));
        };
        Ok(Self {
            uri: uri.clone(),
            expires_at: inspection.expires_at,
        })
    }

    pub(crate) fn fields(&self, scope: &str) -> Result<(ClusterId, Vec<&str>)> {
        let mut fields = self
            .uri
            .strip_prefix(SPIFFE_PREFIX)
            .ok_or_else(|| Error::denied("grant URI is not a capsid identity"))?
            .split('/');
        let cluster = fields.next().map(field).transpose()?;
        match (cluster, fields.next()) {
            (Some(cluster), Some(actual)) if actual == scope => Ok((cluster, fields.collect())),
            _ => Err(Error::denied("certificate does not carry this grant")),
        }
    }
}

pub fn field<T>(value: &str) -> Result<T>
where
    T: FromStr<Err: StdError + Send + Sync + 'static>,
{
    value
        .parse()
        .map_err(|error| Error::denied("grant field is malformed").with_source(error))
}
