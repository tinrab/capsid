use std::{sync::RwLock, time::Duration};

use capsid_core::sync;
use capsid_model::{ClusterId, NodeId, cluster::Role, time::UnixMillis};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::{
    authority::SigningRequest,
    cluster::{Certificate, Info},
    error::{Error, Result},
    inspection::certified,
    pem::leaf,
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
}

// The certificate that this controller signs vouchers with, once it has one.
#[derive(Default)]
pub struct Signatory(RwLock<Option<Signer>>);

impl Signatory {
    // Takes the certificate that the cluster's CA signed for `request`.
    pub fn install(&self, certificate: Certificate, request: SigningRequest) -> Result<()> {
        let der = leaf(&certificate.certificate)?.to_vec();
        *sync::write(&self.0) = Some(Signer {
            certificate,
            der,
            key: request.key,
        });
        Ok(())
    }

    pub fn expires_at(&self) -> Option<UnixMillis> {
        let signer = sync::read(&self.0);
        signer
            .as_ref()
            .map(|signer| signer.certificate.member.expires_at)
    }

    pub fn sign<T: Vouched>(
        &self,
        grant: T,
        bearers: Vec<NodeId>,
        now: UnixMillis,
        ttl: Duration,
    ) -> Result<Voucher> {
        let signer = sync::read(&self.0);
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
}

#[cfg(test)]
mod tests;
