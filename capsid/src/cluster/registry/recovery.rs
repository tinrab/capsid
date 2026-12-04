use capsid_identity::Certificate;
use capsid_model::{NodeId, cluster::Role, time::UnixMillis};
use rusqlite::{OptionalExtension, params};

use super::{Registry, certificates::Receipt, ensure_capacity};
use capsid_cluster_protocol::{RecoveryCertificate, RecoveryRequest, digest};
use capsid_error::{Error, Result};

const MAX_CSR_BYTES: usize = 16 * 1024;

const MAX_RECOVERIES: u32 = 4096;

impl Registry {
    pub(crate) fn recover_credentials(
        &mut self,
        request: &RecoveryRequest,
        current: UnixMillis,
    ) -> Result<RecoveryCertificate> {
        if request.cluster != self.identity.info.id || request.csr.len() > MAX_CSR_BYTES {
            return Err(Error::invalid("invalid credential recovery request"));
        }

        let tx = self.connection.write()?;
        let role: Role = tx
            .query_row(
                "SELECT role FROM nodes WHERE id=?1 AND revoked=0",
                [request.node],
                |row| row.get(0),
            )
            .optional()?
            .ok_or_else(|| Error::denied("recovery requires an existing nonrevoked node"))?;
        let csr_hash = digest(&request.csr);
        let accepted: Option<(NodeId, String, String)> = tx
            .query_row(
                "SELECT node,csr_hash,record FROM credential_recoveries WHERE request=?1",
                [request.request_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        if let Some((node, csr, record)) = accepted {
            if node != request.node || csr != csr_hash {
                return Err(Error::conflict(
                    "recovery request identity conflicts with its accepted receipt",
                ));
            }

            let certificate: Certificate = serde_json::from_str(&record)?;
            let active: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM certificates WHERE hash=?1 AND expires>?2)",
                params![certificate.member.certificate_sha256, current],
                |row| row.get(0),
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
            "SELECT count(*) FROM credential_recoveries",
            [],
            MAX_RECOVERIES,
            "credential recovery history capacity is full",
        )?;
        let certificate =
            capsid_identity::sign(&self.identity, request.node, role, &request.csr, current)?;
        let record = serde_json::to_string(&certificate)?;
        tx.execute(
            "INSERT INTO credential_recoveries VALUES(?1,?2,?3,?4)",
            params![request.request_id, request.node, csr_hash, record],
        )?;
        // Preserve sessions and their generation fence, but retire every previous credential.
        tx.execute("DELETE FROM certificates WHERE node=?1", [request.node])?;
        tx.execute(
            "INSERT INTO certificates VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                certificate.member.certificate_sha256,
                request.node,
                Receipt::Recover(request.request_id),
                csr_hash,
                certificate.member.expires_at,
                record
            ],
        )?;
        tx.commit()?;
        Ok(RecoveryCertificate {
            request: request.clone(),
            certificate,
        })
    }
}
