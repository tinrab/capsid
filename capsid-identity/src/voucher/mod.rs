use std::{
    collections::BTreeMap,
    fmt,
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};

use capsid_core::sync::{self, lock};
use capsid_model::{ClusterId, NodeId, cluster::Role, time::UnixMillis};
use rustls::{
    crypto::aws_lc_rs,
    server::{ClientHello, ResolvesServerCert},
    sign::CertifiedKey,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::{
    cluster::{Certificate, Info},
    controller::ControllerCredentials,
    error::{Error, Result},
    inspection::certified,
    pem::{self, leaf},
    proof::{Purpose, check_proof, prove},
};

// What a voucher can allow.
pub trait Vouched: Serialize + DeserializeOwned {
    const PURPOSE: Purpose;
}

// A controller's word that whoever presents it may do one thing, for a worker
// that has no table to look it up in. Signed with the controller's own key, so
// that it needs no key of the cluster's CA.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Voucher {
    // A `Statement` as JSON, in the bytes that were signed.
    #[serde(with = "capsid_core::encoding")]
    statement: Vec<u8>,

    #[serde(with = "capsid_core::encoding")]
    signature: Vec<u8>,

    // The certificate of the controller that signed it, in DER.
    #[serde(with = "capsid_core::encoding")]
    certificate: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Statement<T> {
    cluster: ClusterId,

    // The nodes that may present it. Without any, it holds for a connection
    // that shows no certificate.
    bearers: Vec<NodeId>,

    expires_at: UnixMillis,

    grant: T,
}

pub struct Opened<T> {
    pub grant: T,

    // The controller that signed it, which may have been removed since.
    pub issuer: NodeId,
}

impl Voucher {
    // What the voucher allows `bearer`, the node in the certificate of the
    // connection that it came over.
    pub fn open<T: Vouched>(
        &self,
        cluster: &Info,
        bearer: Option<NodeId>,
        now: UnixMillis,
    ) -> Result<Opened<T>> {
        let issuer = certified(cluster, &self.certificate)?;
        let member = &issuer.certificate.member;
        if member.role != Role::Controller || member.expires_at <= now {
            return Err(Error::denied(
                "the voucher is not from a controller with a current certificate",
            ));
        }

        check_proof(
            T::PURPOSE,
            &self.certificate,
            &self.statement,
            &self.signature,
        )?;
        let statement: Statement<T> = serde_json::from_slice(&self.statement)?;
        if statement.cluster != cluster.id || statement.expires_at <= now {
            return Err(Error::denied(
                "the voucher ended, or is for another cluster",
            ));
        }

        let named = match bearer {
            Some(bearer) => statement.bearers.contains(&bearer),
            None => statement.bearers.is_empty(),
        };
        if !named {
            return Err(Error::denied("the voucher is for another node"));
        }
        Ok(Opened {
            grant: statement.grant,
            issuer: member.node,
        })
    }
}

struct Signer {
    certificate: Certificate,

    der: Vec<u8>,

    key: String,

    server: Arc<CertifiedKey>,
}

// A voucher signed before, by its purpose, bearers, and grant.
type Kept = BTreeMap<(Purpose, Vec<u8>), (Voucher, UnixMillis)>;

// This controller's own certificates, once it has them: it signs vouchers with
// one and answers connections with the other.
#[derive(Default)]
pub struct Signatory {
    signer: RwLock<Option<Signer>>,

    kept: Mutex<Kept>,
}

impl Signatory {
    pub fn install(&self, credentials: ControllerCredentials) -> Result<()> {
        let ControllerCredentials { certificates, key } = credentials;
        let server = CertifiedKey::from_der(
            pem::certificates(&certificates.server.certificate)?,
            pem::key(&key)?,
            &aws_lc_rs::default_provider(),
        )?;
        let signer = Signer {
            der: leaf(&certificates.member.certificate)?.to_vec(),
            certificate: certificates.member,
            key,
            server: Arc::new(server),
        };
        *sync::write(&self.signer) = Some(signer);
        Ok(())
    }

    // The controller itself, once it has a certificate.
    pub fn node(&self) -> Option<NodeId> {
        let signer = sync::read(&self.signer);
        signer.as_ref().map(|signer| signer.certificate.member.node)
    }

    pub fn sign<T: Vouched>(
        &self,
        grant: T,
        bearers: Vec<NodeId>,
        now: UnixMillis,
        ttl: Duration,
    ) -> Result<Voucher> {
        let signer = sync::read(&self.signer);
        let signer = signer
            .as_ref()
            .ok_or_else(|| Error::busy("this controller has no certificate yet"))?;
        let statement = serde_json::to_vec(&Statement {
            cluster: signer.certificate.member.cluster,
            bearers,
            expires_at: now + ttl,
            grant,
        })?;
        Ok(Voucher {
            signature: prove(T::PURPOSE, &signer.key, &statement)?,
            certificate: signer.der.clone(),
            statement,
        })
    }

    // The voucher it signed for the same before, until half of its time is
    // over. No two signatures are alike, and a table that a worker polls is
    // sent again whenever it changes.
    pub fn sign_once<T: Vouched>(
        &self,
        grant: T,
        bearers: Vec<NodeId>,
        now: UnixMillis,
        ttl: Duration,
    ) -> Result<Voucher> {
        let name = (T::PURPOSE, serde_json::to_vec(&(&bearers, &grant))?);
        let mut kept = lock(&self.kept);
        if let Some((voucher, expires_at)) = kept.get(&name)
            && *expires_at > now + ttl / 2
        {
            return Ok(voucher.clone());
        }

        let voucher = self.sign(grant, bearers, now, ttl)?;
        kept.retain(|_, (_, expires_at)| *expires_at > now);
        kept.insert(name, (voucher.clone(), now + ttl));
        Ok(voucher)
    }
}

impl ResolvesServerCert for Signatory {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let signer = sync::read(&self.signer);
        signer.as_ref().map(|signer| Arc::clone(&signer.server))
    }
}

impl fmt::Debug for Signatory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Signatory")
            .field("node", &self.node())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests;
