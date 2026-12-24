use std::time::Duration;

use capsid_error::{Error, Result};
use capsid_identity::{Certified, Info, Membership, PeerDigest, Purpose, check_proof, prove};
use capsid_model::{ClusterId, time::UnixMillis};
use serde::{Deserialize, Serialize};

use crate::Renewal;

// How far the clocks of a member and the leader may be apart.
const CLOCK_MARGIN: Duration = Duration::from_mins(5);

// Renews a certificate that ended. No TLS handshake takes that certificate any
// more, so the request carries it, with a signature of its key.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LateRenewal {
    pub cluster: ClusterId,

    pub renewal: Renewal,

    pub sent_at: UnixMillis,

    #[serde(with = "capsid_core::encoding")]
    pub certificate: Vec<u8>,

    #[serde(with = "capsid_core::encoding")]
    pub signature: Vec<u8>,
}

impl LateRenewal {
    pub fn sign(membership: &Membership, renewal: Renewal, now: UnixMillis) -> Result<Self> {
        let certificate = capsid_identity::certificates(&membership.certificate.certificate)?
            .into_iter()
            .next()
            .ok_or_else(|| Error::corrupt("the membership holds no certificate"))?;
        let mut request = Self {
            cluster: membership.cluster.id,
            renewal,
            sent_at: now,
            certificate: certificate.to_vec(),
            signature: Vec::new(),
        };
        request.signature = prove(
            Purpose::LateRenewal,
            &membership.key,
            &request.signing_bytes()?,
        )?;
        Ok(request)
    }

    fn signing_bytes(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(&(
            self.cluster,
            self.renewal.request_id,
            &self.renewal.csr,
            self.sent_at,
            PeerDigest::of(&self.certificate),
        ))?)
    }

    // The member that signed this. Whether it may have another certificate is for
    // the registry to say.
    pub fn verify(&self, cluster: &Info, now: UnixMillis) -> Result<Certified> {
        if self.cluster != cluster.id {
            return Err(Error::denied("the renewal is for another cluster"));
        }

        if now.duration_since(self.sent_at) > CLOCK_MARGIN
            || self.sent_at.duration_since(now) > CLOCK_MARGIN
        {
            return Err(Error::denied(
                "the renewal was signed at another time; check the clock of this host",
            ));
        }

        let certified = capsid_identity::certified(cluster, &self.certificate)?;
        check_proof(
            Purpose::LateRenewal,
            &self.certificate,
            &self.signing_bytes()?,
            &self.signature,
        )?;
        Ok(certified)
    }
}
