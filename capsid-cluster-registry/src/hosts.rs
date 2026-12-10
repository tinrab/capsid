use std::collections::BTreeSet;

use capsid_database::records;
use capsid_error::{Error, Result};
use capsid_identity::Certificate;
use capsid_model::{NodeId, cluster::Role, time::UnixMillis};
use capsid_protocol::ContentDigest;
use rusqlite::params;

use crate::{
    Registry,
    certificates::{DELETE_MEMBER_CERTIFICATES, Receipt, insert_certificate},
};

pub(crate) const ADD_WORKER_ROLE: &str =
    "INSERT OR IGNORE INTO nodes (id, role) VALUES (?1, 'worker')";

const WORKER_REVOKED: &str = "SELECT revoked FROM nodes WHERE id = ?1 AND role = 'worker'";

impl Registry {
    // The nodes that run a controller, whose own workers it vouches for.
    pub fn controller_nodes(&self) -> Result<BTreeSet<NodeId>> {
        let mut statement = self
            .connection
            .prepare_cached("SELECT node FROM controllers")?;
        let nodes = statement.query_map([], |row| row.get(0))?;
        Ok(nodes.collect::<Result<_, _>>()?)
    }

    // Makes a controller's host a worker too. The certificate replaces the
    // ones the host had, which it asks for after losing or outliving them.
    pub fn enroll_host(
        &mut self,
        node: NodeId,
        csr: &[u8],
        current: UnixMillis,
    ) -> Result<Certificate> {
        let tx = self.connection.write()?;
        records::execute(&tx, ADD_WORKER_ROLE, [node])?;
        if records::one(&tx, WORKER_REVOKED, [node])? {
            return Err(Error::denied(
                "the worker on this controller's host was revoked; start the daemon with --no-worker",
            ));
        }

        let certificate = capsid_identity::sign(&self.identity, node, Role::Worker, csr, current)?;
        let hash = ContentDigest::of(csr);
        records::execute(&tx, DELETE_MEMBER_CERTIFICATES, params![node, Role::Worker])?;
        insert_certificate(
            &tx,
            &certificate,
            node,
            &Receipt::Host(hash.clone()),
            &hash,
            &serde_json::to_string(&certificate)?,
        )?;
        tx.commit()?;
        Ok(certificate)
    }
}
