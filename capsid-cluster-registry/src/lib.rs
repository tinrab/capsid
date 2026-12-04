mod bindings;
mod certificates;
pub mod placement;
mod recovery;
mod sessions;
mod tokens;

pub mod relay;

use std::{iter, net::SocketAddr, num::NonZeroU64, path::Path, sync::Arc};

pub use bindings::authorize_peer;
use capsid_host::StateLayout;
use capsid_identity::{Identity, PeerDigest};
use capsid_model::{NodeId, access::ApiEndpoint, cluster::Endpoint, time::UnixMillis};
use capsid_authority::{Authority, FIRST_MEMBER, ReplicatedConnection, registry_path};
use capsid_store::ControllerStore;
pub use certificates::authorize;
use rusqlite::{Connection, OptionalExtension, Params, params};
pub use sessions::check_epoch;

use capsid_cluster_protocol::{digest, present};
use capsid_error::{Error, Result};

pub struct Registry {
    pub connection: ReplicatedConnection,
    pub identity: Arc<Identity>,
}

// The network API of each controller that serves one, in member order.
pub fn api_endpoints(connection: &Connection) -> Result<Vec<ApiEndpoint>> {
    let mut statement = connection
        .prepare("SELECT node, api FROM controllers WHERE api IS NOT NULL ORDER BY member")?;
    let endpoints = statement
        .query_map([], |row| {
            Ok(ApiEndpoint {
                node: row.get(0)?,
                address: row.get(1)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(endpoints)
}

pub fn controller_node(connection: &Connection, member: u64) -> Result<Option<NodeId>> {
    Ok(connection
        .query_row(
            "SELECT node FROM controllers WHERE member=?1",
            [member as i64],
            |row| row.get(0),
        )
        .optional()?)
}

pub fn controllers(connection: &Connection) -> Result<Vec<Endpoint>> {
    let mut statement = connection.prepare("SELECT address FROM controllers ORDER BY member")?;
    let addresses = statement
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(addresses
        .iter()
        .filter_map(|address| address.parse::<SocketAddr>().ok())
        .filter_map(|address| Endpoint::try_from(address).ok())
        .collect())
}

pub fn controller_epoch(connection: &Connection) -> Result<u64> {
    let generation: i64 = connection.query_row(
        "SELECT generation FROM controller_epoch WHERE id=1",
        [],
        |r| r.get(0),
    )?;
    Ok(u64::try_from(generation)?)
}

pub fn accepted_epoch(connection: &Connection) -> Result<NonZeroU64> {
    NonZeroU64::new(controller_epoch(connection)?)
        .ok_or_else(|| Error::busy("cluster listener has no accepted incarnation"))
}

fn ensure_capacity(
    connection: &Connection,
    sql: &str,
    params: impl Params,
    maximum: u32,
    full: &'static str,
) -> Result<()> {
    let count: u32 = connection.query_row(sql, params, |r| r.get(0))?;
    if count >= maximum {
        return Err(Error::quota(full));
    }
    Ok(())
}

impl Registry {
    pub fn initialize(authority: &Authority, identity: &Identity) -> Result<()> {
        let mut connection = ReplicatedConnection::open_registry(authority)?;
        let existing = |connection: &ReplicatedConnection| -> Result<bool> {
            Ok(connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM identity WHERE id=1)",
                [],
                |r| r.get(0),
            )?)
        };
        if !existing(&connection)? && !connection.leader() {
            // A joining controller receives the identity from the leader,
            // which needs this controller's listener running first.
            return Ok(());
        }

        if !existing(&connection)? {
            let tx = connection.write()?;
            tx.execute(
                "INSERT INTO identity VALUES(1,?1,?2)",
                params![
                    identity.info.id.to_string(),
                    digest(identity.info.ca_certificate.as_bytes())
                ],
            )?;
            tx.execute("INSERT OR IGNORE INTO controller_epoch VALUES(1,0)", [])?;
            // The bootstrapping controller is the group's first member.
            tx.execute(
                "INSERT INTO nodes(id,role) VALUES(?1,'controller')",
                [identity.node],
            )?;
            tx.execute(
                "INSERT INTO controllers(member,node,address) VALUES(?1,?2,?3)",
                params![
                    FIRST_MEMBER as i64,
                    identity.node,
                    SocketAddr::from(identity.endpoint).to_string()
                ],
            )?;
            tx.commit()?;
        }
        Self::open(authority, identity.clone()).map(|_| ())
    }

    // Records where a controller serves the network API, so that clients
    // and followers can name it.
    pub fn record_api(&mut self, node: NodeId, api: SocketAddr) -> Result<()> {
        let tx = self.connection.write()?;
        let changed = tx.execute(
            "UPDATE controllers SET api=?2 WHERE node=?1",
            params![node, api.to_string()],
        )?;
        if changed == 0 {
            return Err(Error::not_found(
                "controller is not a member of this cluster",
            ));
        }

        tx.commit()?;
        Ok(())
    }

    pub fn initialized(root: &Path) -> Result<bool> {
        let path = registry_path(&root.controller_db());
        if !present(&path)? {
            return Ok(false);
        }

        let connection =
            Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let exists: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='identity')",
            [],
            |r| r.get(0),
        )?;
        Ok(exists
            && connection.query_row("SELECT EXISTS(SELECT 1 FROM identity)", [], |r| r.get(0))?)
    }

    pub fn open(authority: &Authority, identity: impl Into<Arc<Identity>>) -> Result<Self> {
        let identity = identity.into();
        let connection = ReplicatedConnection::open_registry(authority)?;
        let (cluster, ca): (String, String) = connection
            .query_row("SELECT cluster,ca FROM identity WHERE id=1", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .optional()?
            .ok_or_else(|| {
                Error::internal("cluster registry is missing; restore accepted enrollment history")
            })?;
        if cluster != identity.info.id.to_string()
            || ca != digest(identity.info.ca_certificate.as_bytes())
        {
            return Err(Error::internal(
                "cluster registry and signing identity do not match",
            ));
        }
        Ok(Self {
            connection,
            identity,
        })
    }

    pub fn load(store: &ControllerStore, root: &Path) -> Result<Self> {
        Self::open(&store.authority(), Identity::load(root)?)
    }

    pub fn controller_endpoints(&self) -> Result<Vec<Endpoint>> {
        let own = self.identity.endpoint;
        Ok(iter::once(own)
            .chain(
                controllers(&self.connection)?
                    .into_iter()
                    .filter(|endpoint| *endpoint != own),
            )
            .collect())
    }

    pub fn revoke(&mut self, node: NodeId) -> Result<()> {
        let tx = self.connection.write()?;
        if tx.execute("UPDATE nodes SET revoked=1 WHERE id=?1", [node])? == 0 {
            return Err(Error::not_found("cluster node is unknown"));
        }
        Ok(tx.commit()?)
    }

    // Revokes a worker the operator declared lost; controllers leave through
    // their own removal, which keeps the consensus group's membership.
    pub fn forget(&mut self, node: NodeId) -> Result<()> {
        let tx = self.connection.write()?;
        let role: Option<String> = tx
            .query_row("SELECT role FROM nodes WHERE id=?1", [node], |r| r.get(0))
            .optional()?;
        match role.as_deref() {
            None => return Err(Error::not_found("cluster node is unknown")),
            Some("worker") => {}
            Some(_) => {
                return Err(Error::conflict(
                    "only a worker can be forgotten; remove a controller with its member ID",
                ));
            }
        }

        tx.execute(
            "UPDATE nodes SET revoked=1, forgotten=1 WHERE id=?1",
            [node],
        )?;
        Ok(tx.commit()?)
    }

    pub fn remove_controller(&mut self, member: u64) -> Result<()> {
        let tx = self.connection.write()?;
        let member = i64::try_from(member)?;
        let node: Option<String> = tx
            .query_row(
                "SELECT node FROM controllers WHERE member=?1",
                [member],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(node) = node {
            tx.execute("DELETE FROM controllers WHERE member=?1", [member])?;
            tx.execute("UPDATE nodes SET revoked=1 WHERE id=?1", [node])?;
        }
        Ok(tx.commit()?)
    }

    pub fn controller_revoked(&self, node: NodeId) -> Result<bool> {
        Ok(self
            .connection
            .query_row(
                "SELECT revoked FROM nodes WHERE id=?1 AND role='controller'",
                [node],
                |r| r.get::<_, bool>(0),
            )
            .optional()?
            .unwrap_or(false))
    }
}

// An authenticated worker's call, with the registry and store it may change.
pub struct Worker<'a> {
    pub root: &'a Path,
    pub registry: &'a mut Registry,
    pub store: &'a mut ControllerStore,
    pub peer: &'a PeerDigest,
    pub epoch: NonZeroU64,
    pub now: UnixMillis,
}
