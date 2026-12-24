use capsid_cluster_protocol::{RecoveryCertificate, RecoveryRequest};
use capsid_core::{len_u64, units::KIB};
use capsid_database::records;
use capsid_error::{Error, Result};
use capsid_identity::Certificate;
use capsid_model::{NodeId, cluster::Role, time::UnixMillis};
use capsid_protocol::ContentDigest;
use rusqlite::params;

use crate::{
    Registry,
    certificates::{DELETE_MEMBER_CERTIFICATES, Receipt, insert_certificate},
    ensure_capacity,
};

const LIVE_NODE_ROLE: &str =
    "SELECT role FROM nodes WHERE id = ?1 AND revoked = 0 AND role <> 'controller'";

const RECOVERY_BY_REQUEST: &str =
    "SELECT node, csr_sha256, record FROM credential_recoveries WHERE request = ?1";

const LIVE_CERTIFICATE_EXISTS: &str =
    "SELECT EXISTS(SELECT 1 FROM certificates WHERE sha256 = ?1 AND expires_at > ?2)";

const COUNT_CREDENTIAL_RECOVERIES: &str = "SELECT COUNT(*) FROM credential_recoveries";

const INSERT_CREDENTIAL_RECOVERY: &str =
    "INSERT INTO credential_recoveries (request, node, csr_sha256, record) VALUES (?1, ?2, ?3, ?4)";

const MAX_CSR_BYTES: u64 = 16 * KIB;

const MAX_RECOVERIES: u64 = 4096;

impl Registry {
    pub fn recover_credentials(
        &mut self,
        request: &RecoveryRequest,
        now: UnixMillis,
    ) -> Result<RecoveryCertificate> {
        if request.cluster != self.identity.info.id || len_u64(request.csr.len()) > MAX_CSR_BYTES {
            return Err(Error::invalid("invalid credential recovery request"));
        }

        let ttl = self.certificate_ttl();
        let tx = self.connection.write()?;
        let role: Role = records::value(&tx, LIVE_NODE_ROLE, [request.node])?
            .ok_or_else(|| Error::denied("recovery requires an existing nonrevoked node"))?;
        let csr_sha256 = ContentDigest::of(&request.csr);
        let accepted: Option<(NodeId, ContentDigest, String)> =
            records::row(&tx, RECOVERY_BY_REQUEST, [request.request_id], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?;
        if let Some((node, csr, record)) = accepted {
            if node != request.node || csr != csr_sha256 {
                return Err(Error::conflict(
                    "recovery request identity conflicts with its accepted receipt",
                ));
            }

            let certificate: Certificate = records::decode(&record)?;
            let active: bool = records::exists(
                &tx,
                LIVE_CERTIFICATE_EXISTS,
                params![certificate.member.certificate_sha256, now],
            )?;
            if !active {
                return Err(Error::conflict(
                    "recovery receipt is expired or superseded; generate a fresh node request",
                ));
            }
            return Ok(RecoveryCertificate {
                request: request.clone(),
                certificate,
            });
        }

        ensure_capacity(
            &tx,
            COUNT_CREDENTIAL_RECOVERIES,
            [],
            MAX_RECOVERIES,
            "credential recovery history capacity is full",
        )?;
        let certificate =
            capsid_identity::sign(&self.identity, request.node, role, &request.csr, now, ttl)?;
        let record = records::encode(&certificate)?;
        records::execute(
            &tx,
            INSERT_CREDENTIAL_RECOVERY,
            params![request.request_id, request.node, csr_sha256, record],
        )?;
        // Preserve sessions and their generation fence, but retire every previous credential.
        records::execute(&tx, DELETE_MEMBER_CERTIFICATES, params![request.node, role])?;
        insert_certificate(
            &tx,
            &certificate,
            request.node,
            &Receipt::Recover(request.request_id),
            &csr_sha256,
            &record,
        )?;
        tx.commit()?;
        Ok(RecoveryCertificate {
            request: request.clone(),
            certificate,
        })
    }
}
